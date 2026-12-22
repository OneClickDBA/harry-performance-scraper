// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package postgresql

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/OneClickDBA/harry-performance-scraper/collector"
	"github.com/jackc/pgx/v5"
)

func TestSampleWriteLogArgsOmitsZeroCounts(t *testing.T) {
	tests := []struct {
		name    string
		batch   collector.SampleBatch
		summary collector.ScrapeSummary
		want    []any
	}{
		{
			name:    "empty write",
			summary: collector.ScrapeSummary{DurationSeconds: 0.01},
			want:    []any{"collection_duration", 0.01},
		},
		{
			name: "scheduled batch with nonzero counts and errors",
			batch: collector.SampleBatch{
				Performance:      collector.PerformanceSamples{SQL: []collector.SQLSample{{}}},
				ScrapeStatuses:   []collector.ScrapeStatusSample{{}, {}},
				DiagnosticEvents: []collector.DiagnosticAlertEvent{{}},
				Runtime:          &collector.RuntimeSample{Scheduler: "scheduled"},
			},
			summary: collector.ScrapeSummary{TotalErrors: 1, DurationSeconds: 0.25},
			want: []any{
				"scheduler", "scheduled",
				"sql_samples", 1,
				"scrape_statuses", 2,
				"diagnostic_events", 1,
				"errors", 1,
				"collection_duration", 0.25,
			},
		},
		{
			name: "single collector database write",
			batch: collector.SampleBatch{
				ScrapeStatuses: []collector.ScrapeStatusSample{{Collector: "harm.alert_log", Database: "first_26ai"}},
			},
			summary: collector.ScrapeSummary{DurationSeconds: 0.02},
			want: []any{
				"collector", "harm.alert_log",
				"database", "first_26ai",
				"scrape_statuses", 1,
				"collection_duration", 0.02,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := sampleWriteLogArgs(tt.batch, tt.summary); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("sampleWriteLogArgs() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestOperationalSchemaDDLFormatsAllIdentifiers(t *testing.T) {
	sqlSamples := pgx.Identifier{"monitoring", "oracle_sql_samples"}
	sink := &Sink{
		databaseStatusTable:       siblingIdentifier(sqlSamples, "oracle_database_status_samples"),
		instanceTable:             siblingIdentifier(sqlSamples, "oracle_instance_samples"),
		resourceLimitTable:        siblingIdentifier(sqlSamples, "oracle_resource_limit_samples"),
		tablespaceTable:           siblingIdentifier(sqlSamples, "oracle_tablespace_samples"),
		asmDiskgroupTable:         siblingIdentifier(sqlSamples, "oracle_asm_diskgroup_samples"),
		systemCounterTable:        siblingIdentifier(sqlSamples, "oracle_system_counter_samples"),
		waitClassTable:            siblingIdentifier(sqlSamples, "oracle_wait_class_samples"),
		systemMetricTable:         siblingIdentifier(sqlSamples, "oracle_system_metric_samples"),
		dataGuardDestinationTable: siblingIdentifier(sqlSamples, "oracle_dataguard_destination_samples"),
		dataGuardLagTable:         siblingIdentifier(sqlSamples, "oracle_dataguard_lag_samples"),
		dataGuardProcessTable:     siblingIdentifier(sqlSamples, "oracle_dataguard_process_samples"),
		scrapeStatusTable:         siblingIdentifier(sqlSamples, "oracle_scrape_status"),
		latestScrapeStatusTable:   siblingIdentifier(sqlSamples, "oracle_latest_scrape_status"),
		runtimeSamplesTable:       siblingIdentifier(sqlSamples, "harry_runtime_samples"),
		latestRuntimeStatusTable:  siblingIdentifier(sqlSamples, "harry_latest_runtime_status"),
	}
	ddl := sink.operationalSchemaDDL() + sink.dataGuardSchemaDDL()
	if strings.Contains(ddl, "%!") {
		t.Fatalf("operational DDL contains an unresolved format directive: %s", ddl)
	}
	for _, table := range []string{
		"oracle_database_status_samples",
		"oracle_instance_samples",
		"oracle_resource_limit_samples",
		"oracle_tablespace_samples",
		"oracle_asm_diskgroup_samples",
		"oracle_system_counter_samples",
		"oracle_wait_class_samples",
		"oracle_system_metric_samples",
		"oracle_dataguard_destination_samples",
		"oracle_dataguard_lag_samples",
		"oracle_dataguard_process_samples",
		"oracle_scrape_status",
		"oracle_latest_scrape_status",
	} {
		if !strings.Contains(ddl, pgx.Identifier{"monitoring", table}.Sanitize()) {
			t.Fatalf("operational DDL does not contain schema-qualified %s", table)
		}
	}
	latestTable := pgx.Identifier{"monitoring", "oracle_latest_scrape_status"}.Sanitize()
	if !strings.Contains(ddl, "create table if not exists "+latestTable) {
		t.Fatalf("operational DDL does not create latest scrape status as a table")
	}
	if strings.Contains(ddl, "create or replace view "+latestTable) {
		t.Fatalf("operational DDL still creates latest scrape status as a view")
	}
	if !strings.Contains(ddl, "primary key (source_database, collector)") {
		t.Fatalf("latest scrape status table does not define its expected primary key")
	}
	for _, collector := range []string{
		"operational.tablespaces",
		"operational.resource_limits",
		"operational.asm_diskgroups",
		"operational.dataguard",
	} {
		if !strings.Contains(ddl, "status.collector = '"+collector+"'") {
			t.Fatalf("latest operational view does not use current status for %s", collector)
		}
	}
	if strings.Count(ddl, "join "+latestTable+" status") != 6 {
		t.Fatalf("latest operational views do not all join the latest scrape status table")
	}
	if strings.Count(ddl, "where samples.collected_at >= current_timestamp - interval '1 day'") != 6 {
		t.Fatalf("latest operational views do not all bound partition history")
	}
	for _, column := range []string{
		"dbid bigint", "db_unique_name text", "database_product text", "database_edition text",
		"database_version text", "database_version_full text", "protection_mode text",
		"protection_level text", "sga_allocated_bytes bigint", "pga_allocated_bytes bigint",
		"pga_max_allocated_bytes bigint", "allocated_bytes bigint",
	} {
		if !strings.Contains(ddl, "add column if not exists "+column) {
			t.Fatalf("operational DDL does not migrate %q", column)
		}
	}
	if !strings.Contains(ddl, "samples.used_percent, samples.allocated_bytes") {
		t.Fatal("latest tablespace view does not expose allocated_bytes")
	}
	if strings.Contains(ddl, "select distinct on (source_database, tablespace_name)") ||
		strings.Contains(ddl, "select distinct on (source_database, resource_name, inst_id)") ||
		strings.Contains(ddl, "select distinct on (source_database, diskgroup_name, inst_id)") {
		t.Fatalf("latest operational views still scan and deduplicate retained history")
	}
}

func TestRuntimeSchemaDDL(t *testing.T) {
	sink := &Sink{
		runtimeSamplesTable:      pgx.Identifier{"monitoring", "harry_runtime_samples"},
		latestRuntimeStatusTable: pgx.Identifier{"monitoring", "harry_latest_runtime_status"},
	}
	ddl := sink.runtimeSchemaDDL()
	if strings.Contains(ddl, "%!") {
		t.Fatalf("runtime DDL contains an unresolved format directive: %s", ddl)
	}
	for _, expected := range []string{
		"create table if not exists \"monitoring\".\"harry_runtime_samples\"",
		"partition by range (observed_at)",
		"create table if not exists \"monitoring\".\"harry_latest_runtime_status\"",
		"primary key (ha_scope, scheduler)",
		"postgresql_write_duration_seconds double precision not null",
		"missed_intervals bigint not null",
	} {
		if !strings.Contains(ddl, expected) {
			t.Fatalf("runtime DDL does not contain %q", expected)
		}
	}
}

func TestConnectionStateSchemaDDL(t *testing.T) {
	sink := &Sink{
		connectionStateTable: pgx.Identifier{"monitoring", "harry_database_connection_state"},
	}
	ddl := sink.connectionStateSchemaDDL()
	for _, expected := range []string{
		"create table if not exists \"monitoring\".\"harry_database_connection_state\"",
		"source_database text primary key",
		"last_probe_duration_seconds double precision",
		"probe_attempts bigint not null",
		"scraper_instance text not null",
	} {
		if !strings.Contains(ddl, expected) {
			t.Fatalf("connection state DDL does not contain %q", expected)
		}
	}
}

func TestHARMSchemaDDL(t *testing.T) {
	sqlSamples := pgx.Identifier{"monitoring", "oracle_sql_samples"}
	sink := &Sink{
		diagnosticEventsTable:     siblingIdentifier(sqlSamples, "oracle_diagnostic_alert_events"),
		diagnosticCheckpointTable: siblingIdentifier(sqlSamples, "oracle_diagnostic_alert_checkpoints"),
		harmIncidentsTable:        siblingIdentifier(sqlSamples, "harm_incidents"),
		harmIncidentEventsTable:   siblingIdentifier(sqlSamples, "harm_incident_events"),
		harmHistoryTable:          siblingIdentifier(sqlSamples, "harm_incident_history"),
	}
	ddl := sink.harmSchemaDDL()
	for _, expected := range []string{
		`create table if not exists "monitoring"."oracle_diagnostic_alert_events"`,
		"partition by range (event_time)",
		`create table if not exists "monitoring"."harm_incidents"`,
		`create table if not exists "monitoring"."harm_incident_history"`,
		`create table if not exists "monitoring"."oracle_diagnostic_alert_checkpoints"`,
		"security definer",
		"set search_path = pg_catalog, pg_temp",
		`revoke all on function "monitoring"."harm_resolve_incident"`,
		// problem_key and the derived fault signature are part of active
		// incident identity, so unrelated ORA-00600 failures on one instance
		// stay separate incidents.
		"create unique index if not exists harm_incidents_active_identity_idx",
		"coalesce(problem_key, '')",
		"coalesce(fault_signature, '')",
		// Superseded indexes share no name with the replacement, so each old
		// definition must be dropped explicitly on existing deployments.
		`drop index if exists "monitoring"."harm_incidents_one_unresolved_key_idx"`,
		`drop index if exists "monitoring"."harm_incidents_unresolved_identity_idx"`,
		// Existing tables are not altered by "create table if not exists".
		`alter table "monitoring"."harm_incidents" add column if not exists fault_signature text`,
		`alter table "monitoring"."oracle_diagnostic_alert_events" add column if not exists fault_signature text`,
		// One alert-log entry can be evidence for several incidents.
		`create table if not exists "monitoring"."harm_incident_events"`,
		"primary key (event_time, event_id, incident_id)",
		"create index if not exists harm_incident_events_incident_idx",
	} {
		if !strings.Contains(ddl, expected) {
			t.Fatalf("HARM DDL does not contain %q", expected)
		}
	}
}

func TestHARMIncidentLifecyclePostgreSQL(t *testing.T) {
	url := os.Getenv("HARRY_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("HARRY_POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	sink, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), collector.PostgreSQLConfig{URL: url}, 0)
	if err != nil {
		t.Fatalf("create PostgreSQL sink: %v", err)
	}
	defer sink.Close()

	const database = "HARM_LIFECYCLE_INTEGRATION_TEST"
	cleanup := func() {
		queries := []string{
			"delete from " + sink.diagnosticEventsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.harmHistoryTable.Sanitize() + " where incident_id in (select incident_id from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1)",
			"delete from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.diagnosticCheckpointTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.scrapeStatusTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.latestScrapeStatusTable.Sanitize() + " where source_database = $1",
		}
		for _, query := range queries {
			if _, err := sink.pool.Exec(context.Background(), query, database); err != nil {
				t.Errorf("clean up HARM integration data: %v", err)
			}
		}
	}
	cleanup()
	defer cleanup()

	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	event := collector.DiagnosticAlertEvent{
		EventID: "harm-event-1", EventTime: base, CollectedAt: base.Add(time.Minute),
		Database: database, InstID: 1, RecordID: 100, ORACode: "ORA-00600",
		MessageText: "ORA-00600: integration test",
		Faults:      []collector.DiagnosticFault{{ORACode: "ORA-00600"}},
	}
	checkpoint := collector.DiagnosticCheckpoint{
		Database: database, ScannedThrough: base.Add(time.Minute), UpdatedAt: base.Add(time.Minute),
	}
	write := func(events ...collector.DiagnosticAlertEvent) {
		t.Helper()
		if err := sink.WriteSamples(ctx, collector.SampleBatch{
			DiagnosticEvents: events, DiagnosticCheckpoints: []collector.DiagnosticCheckpoint{checkpoint},
		}, collector.ScrapeSummary{}); err != nil {
			t.Fatalf("write HARM integration samples: %v", err)
		}
	}
	write(event)
	write(event) // overlapping collection must not increase the occurrence count.

	var incidentID, occurrences int64
	var state string
	if err := sink.pool.QueryRow(ctx, "select incident_id, occurrence_count, state from "+sink.harmIncidentsTable.Sanitize()+" where source_database = $1", database).Scan(&incidentID, &occurrences, &state); err != nil {
		t.Fatalf("read initial HARM incident: %v", err)
	}
	if occurrences != 1 || state != "OPEN" {
		t.Fatalf("unexpected initial incident: occurrences=%d state=%s", occurrences, state)
	}

	acknowledge := siblingIdentifier(sink.harmIncidentsTable, "harm_acknowledge_incident").Sanitize()
	resolve := siblingIdentifier(sink.harmIncidentsTable, "harm_resolve_incident").Sanitize()
	var outcome string
	if err := sink.pool.QueryRow(ctx, "select outcome from "+acknowledge+"($1, $2, $3, $4)", incidentID, 7, "operator", "VIEW").Scan(&outcome); err != nil {
		t.Fatalf("run non-confirming acknowledge: %v", err)
	}
	if outcome != "CONFIRMATION_REQUIRED" {
		t.Fatalf("non-confirming acknowledge outcome = %q", outcome)
	}
	if err := sink.pool.QueryRow(ctx, "select outcome from "+acknowledge+"($1, $2, $3, $4)", incidentID, 7, "operator", "ACKNOWLEDGE").Scan(&outcome); err != nil {
		t.Fatalf("acknowledge incident: %v", err)
	}
	if outcome != "ACKNOWLEDGED" {
		t.Fatalf("acknowledge outcome = %q", outcome)
	}
	if err := sink.pool.QueryRow(ctx, "select outcome from "+resolve+"($1, $2, $3, $4)", incidentID, 7, "operator", "RESOLVE").Scan(&outcome); err != nil {
		t.Fatalf("resolve incident: %v", err)
	}
	if outcome != "RESOLVED" {
		t.Fatalf("resolve outcome = %q", outcome)
	}
	if err := sink.pool.QueryRow(ctx, "select outcome from "+resolve+"($1, $2, $3, $4)", incidentID, 7, "operator", "RESOLVE").Scan(&outcome); err != nil {
		t.Fatalf("repeat resolve incident: %v", err)
	}
	if outcome != "ALREADY_RESOLVED" {
		t.Fatalf("repeat resolve outcome = %q", outcome)
	}

	late := event
	late.EventID = "harm-event-late"
	late.RecordID = 101
	late.EventTime = base.Add(10 * time.Second)
	late.MessageText = "ORA-00600: delayed integration evidence"
	write(late)

	var resolvedAt time.Time
	if err := sink.pool.QueryRow(ctx, "select occurrence_count, resolved_at from "+sink.harmIncidentsTable.Sanitize()+" where incident_id = $1", incidentID).Scan(&occurrences, &resolvedAt); err != nil {
		t.Fatalf("read resolved incident after delayed event: %v", err)
	}
	if occurrences != 2 {
		t.Fatalf("delayed occurrence count = %d, want 2", occurrences)
	}

	newEvent := event
	newEvent.EventID = "harm-event-after-resolution"
	newEvent.RecordID = 102
	newEvent.EventTime = resolvedAt.Add(time.Second)
	newEvent.CollectedAt = newEvent.EventTime.Add(time.Second)
	newEvent.MessageText = "ORA-00600: new incident after resolution"
	write(newEvent)

	var incidentCount, openCount, historyCount int
	if err := sink.pool.QueryRow(ctx, "select count(*), count(*) filter (where state = 'OPEN') from "+sink.harmIncidentsTable.Sanitize()+" where source_database = $1", database).Scan(&incidentCount, &openCount); err != nil {
		t.Fatalf("count HARM incidents: %v", err)
	}
	if err := sink.pool.QueryRow(ctx, "select count(*) from "+sink.harmHistoryTable.Sanitize()+" where incident_id = $1", incidentID).Scan(&historyCount); err != nil {
		t.Fatalf("count HARM transitions: %v", err)
	}
	if incidentCount != 2 || openCount != 1 || historyCount != 3 {
		t.Fatalf("unexpected lifecycle totals: incidents=%d open=%d first_history=%d", incidentCount, openCount, historyCount)
	}

	var publicCanExecute bool
	functionSignature := siblingIdentifier(sink.harmIncidentsTable, "harm_resolve_incident").Sanitize() + "(bigint,bigint,text,text)"
	if err := sink.pool.QueryRow(ctx, "select has_function_privilege('public', $1, 'EXECUTE')", functionSignature).Scan(&publicCanExecute); err != nil {
		t.Fatalf("check PUBLIC HARM function privilege: %v", err)
	}
	if publicCanExecute {
		t.Fatal("PUBLIC unexpectedly has EXECUTE on HARM resolution function")
	}
}

func TestRuntimeQueuePreservesOrderAndIsDrained(t *testing.T) {
	sink := &Sink{}
	first := collector.RuntimeSample{Scheduler: "activity"}
	second := collector.RuntimeSample{Scheduler: "scheduled"}
	sink.queueRuntime(first, second)

	got := sink.takePendingRuntime(true)
	if len(got) != 2 || got[0].Scheduler != "activity" || got[1].Scheduler != "scheduled" {
		t.Fatalf("unexpected runtime queue: %+v", got)
	}
	if remaining := sink.takePendingRuntime(true); len(remaining) != 0 {
		t.Fatalf("runtime queue was not drained: %+v", remaining)
	}
}

func TestOperationalAnalyticsColumnsPostgreSQL(t *testing.T) {
	url := os.Getenv("HARRY_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("HARRY_POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	sink, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), collector.PostgreSQLConfig{URL: url}, 0)
	if err != nil {
		t.Fatalf("create PostgreSQL sink: %v", err)
	}
	defer sink.Close()

	const database = "HARRY_ANALYTICS_COLUMNS_INTEGRATION_TEST"
	collectedAt := time.Now().UTC().Truncate(time.Second)
	dbid := int64(123456789)
	uniqueName, product, edition := "PROD_EU", "Oracle Database 19c Enterprise Edition", "Enterprise Edition"
	version, versionFull := "19.0.0.0.0", "19.28.0.0.0"
	protectionMode, protectionLevel := "MAXIMUM PERFORMANCE", "MAXIMUM PERFORMANCE"
	sga, pga, pgaMax, allocated := int64(64<<30), int64(8<<30), int64(12<<30), int64(1500<<20)

	cleanup := func() {
		for _, table := range []pgx.Identifier{
			sink.databaseStatusTable, sink.instanceTable, sink.tablespaceTable, sink.systemCounterTable,
		} {
			if _, err := sink.pool.Exec(context.Background(), "delete from "+table.Sanitize()+" where source_database = $1", database); err != nil {
				t.Errorf("clean up %s: %v", table.Sanitize(), err)
			}
		}
	}
	cleanup()
	defer cleanup()

	batch := collector.SampleBatch{Operational: collector.OperationalSamples{
		DatabaseStatus: []collector.DatabaseStatusSample{{
			CollectedAt: collectedAt, Database: database, InstID: 1, InstanceName: "PROD1",
			InstanceStatus: "OPEN", DatabaseStatus: "ACTIVE", StartupTime: collectedAt.Add(-time.Hour),
			OpenMode: "READ WRITE", DatabaseRole: "PRIMARY", CDB: "YES", ConID: 1,
			ConName: "CDB$ROOT", PlatformName: "Linux x86 64-bit", DBID: &dbid,
			DBUniqueName: &uniqueName, DatabaseProduct: &product, DatabaseEdition: &edition,
			DatabaseVersion: &version, DatabaseVersionFull: &versionFull,
			ProtectionMode: &protectionMode, ProtectionLevel: &protectionLevel,
		}},
		Instances: []collector.InstanceSample{{
			CollectedAt: collectedAt, Database: database, InstID: 1,
			SGAAllocatedBytes: &sga, PGAAllocatedBytes: &pga, PGAMaxAllocatedBytes: &pgaMax,
		}},
		Tablespaces: []collector.TablespaceSample{{
			CollectedAt: collectedAt, Database: database, Tablespace: "APP_DATA", Contents: "PERMANENT",
			UsedBytes: 1, FreeBytes: 2, MaxBytes: 3, UsedPercent: 33.3, AllocatedBytes: &allocated,
		}},
		SystemCounters: []collector.SystemCounterSample{{
			CollectedAt: collectedAt, Database: database, InstID: 1, ConID: 0,
			StatName: "DB CPU", CumulativeValue: 100,
		}},
	}}
	if err := sink.WriteSamples(ctx, batch, collector.ScrapeSummary{}); err != nil {
		t.Fatalf("write operational analytics samples: %v", err)
	}

	var gotDBID, gotSGA, gotAllocated int64
	var gotUniqueName, gotEdition string
	if err := sink.pool.QueryRow(ctx, "select dbid, db_unique_name, database_edition from "+sink.databaseStatusTable.Sanitize()+" where source_database = $1", database).Scan(&gotDBID, &gotUniqueName, &gotEdition); err != nil {
		t.Fatalf("read database identity: %v", err)
	}
	if err := sink.pool.QueryRow(ctx, "select sga_allocated_bytes from "+sink.instanceTable.Sanitize()+" where source_database = $1", database).Scan(&gotSGA); err != nil {
		t.Fatalf("read instance memory: %v", err)
	}
	if err := sink.pool.QueryRow(ctx, "select allocated_bytes from "+sink.tablespaceTable.Sanitize()+" where source_database = $1", database).Scan(&gotAllocated); err != nil {
		t.Fatalf("read tablespace allocation: %v", err)
	}
	if gotDBID != dbid || gotUniqueName != uniqueName || gotEdition != edition || gotSGA != sga || gotAllocated != allocated {
		t.Fatalf("unexpected persisted analytics fields: dbid=%d unique=%q edition=%q sga=%d allocated=%d", gotDBID, gotUniqueName, gotEdition, gotSGA, gotAllocated)
	}
}

func TestRequeueRuntimePlacesFailedBatchBeforeNewSamples(t *testing.T) {
	sink := &Sink{}
	sink.queueRuntime(collector.RuntimeSample{Scheduler: "new"})
	sink.requeueRuntime([]collector.RuntimeSample{{Scheduler: "failed"}})

	got := sink.takePendingRuntime(true)
	if len(got) != 2 || got[0].Scheduler != "failed" || got[1].Scheduler != "new" {
		t.Fatalf("unexpected requeued runtime samples: %+v", got)
	}
}

func TestRuntimeQueueFlushInterval(t *testing.T) {
	sink := &Sink{runtimeFlushInterval: time.Hour}
	sink.queueRuntime(collector.RuntimeSample{Scheduler: "first"})
	if got := sink.takePendingRuntime(false); len(got) != 1 {
		t.Fatalf("initial runtime flush returned %d samples, want 1", len(got))
	}
	sink.queueRuntime(collector.RuntimeSample{Scheduler: "second"})
	if got := sink.takePendingRuntime(false); len(got) != 0 {
		t.Fatalf("runtime flush inside interval returned %d samples, want 0", len(got))
	}
	if got := sink.takePendingRuntime(true); len(got) != 1 || got[0].Scheduler != "second" {
		t.Fatalf("forced runtime flush returned unexpected samples: %+v", got)
	}
}

func TestRepositoryIngestSchemaDDL(t *testing.T) {
	sink := &Sink{repositoryIngestTable: pgx.Identifier{"monitoring", "harry_repository_daily_ingest"}}
	ddl := sink.repositoryIngestSchemaDDL()
	if strings.Contains(ddl, "%!") {
		t.Fatalf("repository ingestion DDL contains an unresolved format directive: %s", ddl)
	}
	for _, expected := range []string{
		"create table if not exists \"monitoring\".\"harry_repository_daily_ingest\"",
		"partition by range (sample_day)",
		"primary key (sample_day, source_database)",
		"database_activity_sample_rows bigint not null default 0",
		"sql_cursor_metadata_writes bigint not null default 0",
		"dataguard_destination_rows bigint not null default 0",
		"dataguard_lag_rows bigint not null default 0",
		"dataguard_process_rows bigint not null default 0",
		"last_flushed_at timestamptz not null",
	} {
		if !strings.Contains(ddl, expected) {
			t.Fatalf("repository ingestion DDL does not contain %q", expected)
		}
	}
}

func TestCollectRepositoryIngest(t *testing.T) {
	first := time.Date(2026, 8, 27, 23, 59, 0, 0, time.UTC)
	nextDay := first.Add(2 * time.Minute)
	counts := collectRepositoryIngest(collector.SampleBatch{
		AdditionalMetrics: []collector.MetricSample{{CollectedAt: first, Database: "DB1"}},
		Performance: collector.PerformanceSamples{
			SQL:              []collector.SQLSample{{CollectedAt: first, Database: "DB1"}},
			SQLDetails:       []collector.SQLSample{{CollectedAt: first, Database: "DB1"}},
			SQLTexts:         []collector.SQLTextSample{{CollectedAt: first, Database: "DB1"}},
			SQLPlans:         []collector.SQLPlanOperation{{CollectedAt: first, Database: "DB1"}},
			Sessions:         []collector.SessionSample{{CollectedAt: nextDay, Database: "DB1"}},
			BlockingSessions: []collector.BlockingSessionSample{{CollectedAt: nextDay, Database: "DB1"}},
			DatabaseActivity: []collector.DatabaseActivitySample{{SampleTime: nextDay, Database: "DB2"}},
		},
		Operational: collector.OperationalSamples{
			DatabaseStatus:        []collector.DatabaseStatusSample{{CollectedAt: nextDay, Database: "DB1"}},
			Instances:             []collector.InstanceSample{{CollectedAt: nextDay, Database: "DB1"}},
			ResourceLimits:        []collector.ResourceLimitSample{{CollectedAt: nextDay, Database: "DB1"}},
			Tablespaces:           []collector.TablespaceSample{{CollectedAt: nextDay, Database: "DB1"}},
			ASMDiskgroups:         []collector.ASMDiskgroupSample{{CollectedAt: nextDay, Database: "DB1"}},
			SystemCounters:        []collector.SystemCounterSample{{CollectedAt: nextDay, Database: "DB1"}},
			WaitClasses:           []collector.WaitClassSample{{CollectedAt: nextDay, Database: "DB1"}},
			SystemMetrics:         []collector.SystemMetricSample{{CollectedAt: nextDay, Database: "DB1"}},
			DataGuardDestinations: []collector.DataGuardDestinationSample{{CollectedAt: nextDay, Database: "DB1"}},
			DataGuardLag:          []collector.DataGuardLagSample{{CollectedAt: nextDay, Database: "DB1"}},
			DataGuardProcesses:    []collector.DataGuardProcessSample{{CollectedAt: nextDay, Database: "DB1"}},
		},
		ScrapeStatuses: []collector.ScrapeStatusSample{{CollectedAt: nextDay, Database: "DB1"}},
	})

	if len(counts) != 3 {
		t.Fatalf("accounting groups = %d, want 3", len(counts))
	}
	firstEntry := counts[repositoryIngestKey{day: dayStartUTC(first), database: "DB1"}]
	if firstEntry.additionalMetricRows != 1 || firstEntry.sqlSampleRows != 1 ||
		firstEntry.sqlTextWrites != 1 || firstEntry.sqlCursorMetadataWrites != 1 ||
		firstEntry.sqlPlanOperationWrites != 1 {
		t.Fatalf("unexpected first-day counters: %+v", firstEntry)
	}
	if !firstEntry.lastSQLSampleAt.Equal(first) {
		t.Fatalf("last SQL sample = %s, want %s", firstEntry.lastSQLSampleAt, first)
	}

	secondEntry := counts[repositoryIngestKey{day: dayStartUTC(nextDay), database: "DB1"}]
	if secondEntry.sessionSampleRows != 1 || secondEntry.blockingSessionSampleRows != 1 ||
		secondEntry.databaseStatusSampleRows != 1 || secondEntry.instanceSampleRows != 1 ||
		secondEntry.resourceLimitSampleRows != 1 || secondEntry.tablespaceSampleRows != 1 ||
		secondEntry.asmDiskgroupSampleRows != 1 || secondEntry.systemCounterSampleRows != 1 ||
		secondEntry.waitClassSampleRows != 1 || secondEntry.systemMetricSampleRows != 1 ||
		secondEntry.dataGuardDestinationRows != 1 || secondEntry.dataGuardLagRows != 1 ||
		secondEntry.dataGuardProcessRows != 1 ||
		secondEntry.scrapeStatusRows != 1 {
		t.Fatalf("unexpected second-day counters: %+v", secondEntry)
	}
	if !secondEntry.lastSessionSampleAt.Equal(nextDay) {
		t.Fatalf("last session sample = %s, want %s", secondEntry.lastSessionSampleAt, nextDay)
	}

	activityEntry := counts[repositoryIngestKey{day: dayStartUTC(nextDay), database: "DB2"}]
	if activityEntry.databaseActivitySampleRows != 1 ||
		!activityEntry.lastDatabaseActivitySampleAt.Equal(nextDay) {
		t.Fatalf("unexpected activity counters: %+v", activityEntry)
	}
}

func TestRepositoryIngestCountsAddPreservesTimestamps(t *testing.T) {
	first := time.Date(2026, 8, 27, 10, 0, 0, 0, time.UTC)
	last := first.Add(time.Hour)
	counts := repositoryIngestCounts{
		sqlSampleRows:   2,
		firstSampleAt:   last,
		lastSampleAt:    last,
		lastSQLSampleAt: last,
	}
	counts.add(repositoryIngestCounts{
		sqlSampleRows:   3,
		firstSampleAt:   first,
		lastSampleAt:    first,
		lastSQLSampleAt: first,
	})
	if counts.sqlSampleRows != 5 {
		t.Fatalf("SQL rows = %d, want 5", counts.sqlSampleRows)
	}
	if !counts.firstSampleAt.Equal(first) || !counts.lastSampleAt.Equal(last) ||
		!counts.lastSQLSampleAt.Equal(last) {
		t.Fatalf("unexpected merged timestamps: %+v", counts)
	}
}

func TestRepositoryIngestPostgreSQL(t *testing.T) {
	url := os.Getenv("HARRY_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("HARRY_POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	sink, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), collector.PostgreSQLConfig{URL: url}, 0)
	if err != nil {
		t.Fatalf("create PostgreSQL sink: %v", err)
	}
	defer sink.Close()

	day := time.Date(2026, 8, 27, 0, 0, 0, 0, time.UTC)
	first := day.Add(time.Hour)
	last := first.Add(time.Hour)
	const database = "HARRY_REPOSITORY_INGEST_INTEGRATION_TEST"
	key := repositoryIngestKey{day: day, database: database}
	deleteQuery := "delete from " + sink.repositoryIngestTable.Sanitize() +
		" where sample_day = $1 and source_database = $2"
	if _, err := sink.pool.Exec(ctx, deleteQuery, day, database); err != nil {
		t.Fatalf("reset repository accounting test row: %v", err)
	}
	defer func() {
		if _, err := sink.pool.Exec(context.Background(), deleteQuery, day, database); err != nil {
			t.Errorf("clean up repository accounting test row: %v", err)
		}
	}()
	if err := sink.writeRepositoryIngest(ctx, map[repositoryIngestKey]repositoryIngestCounts{
		key: {sqlSampleRows: 2, firstSampleAt: first, lastSampleAt: first, lastSQLSampleAt: first},
	}, first); err != nil {
		t.Fatalf("write first accounting batch: %v", err)
	}
	if err := sink.writeRepositoryIngest(ctx, map[repositoryIngestKey]repositoryIngestCounts{
		key: {sqlSampleRows: 3, sessionSampleRows: 4, firstSampleAt: last, lastSampleAt: last, lastSessionSampleAt: last},
	}, last); err != nil {
		t.Fatalf("write second accounting batch: %v", err)
	}

	var sqlRows, sessionRows int64
	var firstSampleAt, lastSampleAt time.Time
	query := "select sql_sample_rows, session_sample_rows, first_sample_at, last_sample_at from " +
		sink.repositoryIngestTable.Sanitize() + " where sample_day = $1 and source_database = $2"
	if err := sink.pool.QueryRow(ctx, query, day, database).Scan(
		&sqlRows, &sessionRows, &firstSampleAt, &lastSampleAt,
	); err != nil {
		t.Fatalf("read repository accounting: %v", err)
	}
	if sqlRows != 5 || sessionRows != 4 {
		t.Fatalf("rows = sql:%d session:%d, want sql:5 session:4", sqlRows, sessionRows)
	}
	if !firstSampleAt.Equal(first) || !lastSampleAt.Equal(last) {
		t.Fatalf("sample range = %s to %s, want %s to %s", firstSampleAt, lastSampleAt, first, last)
	}
}

func TestSQLCursorMetadataPostgreSQL(t *testing.T) {
	url := os.Getenv("HARRY_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("HARRY_POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	sink, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), collector.PostgreSQLConfig{URL: url}, 0)
	if err != nil {
		t.Fatalf("create PostgreSQL sink: %v", err)
	}
	defer sink.Close()

	const database = "HARRY_CURSOR_METADATA_INTEGRATION_TEST"
	const sqlID = "metadata123"
	childNumber := int64(2)
	planHashValue := int64(987654321)
	parsingSchema := "APP_OWNER"
	firstModule := "JDBC Thin Client"
	changedModule := "Order API"
	first := dayStartUTC(time.Now().UTC()).Add(time.Hour)

	deleteMetadata := "delete from " + sink.sqlCursorMetadataTable.Sanitize() + " where source_database = $1"
	deleteSamples := "delete from " + sink.sqlSamplesTable.Sanitize() + " where source_database = $1"
	if _, err := sink.pool.Exec(ctx, deleteMetadata, database); err != nil {
		t.Fatalf("reset SQL cursor metadata: %v", err)
	}
	if _, err := sink.pool.Exec(ctx, deleteSamples, database); err != nil {
		t.Fatalf("reset SQL samples: %v", err)
	}
	defer func() {
		if _, err := sink.pool.Exec(context.Background(), deleteSamples, database); err != nil {
			t.Errorf("clean up SQL samples: %v", err)
		}
		if _, err := sink.pool.Exec(context.Background(), deleteMetadata, database); err != nil {
			t.Errorf("clean up SQL cursor metadata: %v", err)
		}
	}()

	detail := collector.SQLSample{
		CollectedAt: first, Database: database, InstID: 1, SQLID: sqlID,
		ChildNumber: &childNumber, PlanHashValue: &planHashValue,
		ParsingSchemaName: &parsingSchema, Module: &firstModule,
	}
	performanceSample := detail
	performanceSample.ChildNumber = nil
	performanceSample.ParsingSchemaName = nil
	performanceSample.Module = nil
	performanceSample.Executions = ptr(int64(1))
	if err := sink.WriteSamples(ctx, collector.SampleBatch{
		Performance: collector.PerformanceSamples{
			SQL:        []collector.SQLSample{performanceSample},
			SQLDetails: []collector.SQLSample{detail},
		},
	}, collector.ScrapeSummary{}); err != nil {
		t.Fatalf("write SQL sample and cursor metadata: %v", err)
	}

	enrichedView := siblingIdentifier(sink.sqlSamplesTable, "oracle_sql_samples_enriched").Sanitize()
	var children, gotSchema, gotModule string
	query := "select child_number, parsing_schema_name, module from " + enrichedView +
		" where source_database = $1 and sql_id = $2"
	if err := sink.pool.QueryRow(ctx, query, database, sqlID).Scan(&children, &gotSchema, &gotModule); err != nil {
		t.Fatalf("read enriched SQL sample: %v", err)
	}
	if children != "2" || gotSchema != parsingSchema || gotModule != firstModule {
		t.Fatalf("enriched context = children:%q schema:%q module:%q", children, gotSchema, gotModule)
	}

	writeMetadata := func(sample collector.SQLSample) {
		t.Helper()
		tx, err := sink.pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin metadata transaction: %v", err)
		}
		defer tx.Rollback(ctx)
		if err := sink.writeSQLCursorMetadata(ctx, tx, []collector.SQLSample{sample}); err != nil {
			t.Fatalf("write metadata: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit metadata: %v", err)
		}
	}
	readMetadata := func() (time.Time, string) {
		t.Helper()
		var lastSeen time.Time
		var module string
		query := "select last_seen_at, module from " + sink.sqlCursorMetadataTable.Sanitize() +
			" where source_database = $1 and inst_id = $2 and sql_id = $3 and child_number = $4 and plan_hash_value = $5"
		if err := sink.pool.QueryRow(ctx, query, database, int64(1), sqlID, childNumber, planHashValue).Scan(&lastSeen, &module); err != nil {
			t.Fatalf("read metadata: %v", err)
		}
		return lastSeen, module
	}

	sameDay := detail
	sameDay.CollectedAt = first.Add(time.Hour)
	writeMetadata(sameDay)
	lastSeen, module := readMetadata()
	if !lastSeen.Equal(first) || module != firstModule {
		t.Fatalf("unchanged same-day metadata was rewritten: last_seen=%s module=%q", lastSeen, module)
	}

	changed := sameDay
	changed.CollectedAt = first.Add(2 * time.Hour)
	changed.Module = &changedModule
	writeMetadata(changed)
	lastSeen, module = readMetadata()
	if !lastSeen.Equal(changed.CollectedAt) || module != changedModule {
		t.Fatalf("changed metadata was not stored immediately: last_seen=%s module=%q", lastSeen, module)
	}

	nextDay := changed
	nextDay.CollectedAt = first.Add(24 * time.Hour)
	writeMetadata(nextDay)
	lastSeen, module = readMetadata()
	if !lastSeen.Equal(nextDay.CollectedAt) || module != changedModule {
		t.Fatalf("next-day metadata was not refreshed: last_seen=%s module=%q", lastSeen, module)
	}

	stale := detail
	stale.Database = database + "_STALE"
	stale.CollectedAt = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	writeMetadata(stale)
	deleted, err := sink.deleteExpiredSQLCursorMetadata(ctx, time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("delete expired SQL cursor metadata: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("expired SQL cursor metadata deleted = %d, want 1", deleted)
	}
}

func ptr[T any](value T) *T {
	return &value
}

func TestPartitionDay(t *testing.T) {
	tests := []struct {
		name      string
		parent    pgx.Identifier
		partition string
		want      time.Time
		wantOK    bool
	}{
		{
			name:      "generated partition",
			parent:    pgx.Identifier{"monitoring", "oracle_metric_samples"},
			partition: "oracle_metric_samples_2026_06_26",
			want:      time.Date(2026, 6, 26, 0, 0, 0, 0, time.UTC),
			wantOK:    true,
		},
		{
			name:      "unrelated partition",
			parent:    pgx.Identifier{"oracle_metric_samples"},
			partition: "other_table_2026_06_26",
			wantOK:    false,
		},
		{
			name:      "invalid date suffix",
			parent:    pgx.Identifier{"oracle_metric_samples"},
			partition: "oracle_metric_samples_latest",
			wantOK:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := partitionDay(tt.parent, tt.partition)
			if ok != tt.wantOK {
				t.Fatalf("expected ok=%t, got %t", tt.wantOK, ok)
			}
			if ok && !got.Equal(tt.want) {
				t.Fatalf("expected day %s, got %s", tt.want, got)
			}
		})
	}
}

func TestRetentionDayCutoffUsesStartOfCutoffDay(t *testing.T) {
	cutoff := time.Date(2026, 7, 17, 14, 35, 12, 0, time.FixedZone("CEST", 2*60*60))
	want := time.Date(2026, 7, 17, 0, 0, 0, 0, time.UTC)
	if got := retentionDayCutoff(cutoff); !got.Equal(want) {
		t.Fatalf("retentionDayCutoff() = %s, want %s", got, want)
	}
}

func TestSiblingIdentifier(t *testing.T) {
	tests := []struct {
		name string
		base pgx.Identifier
		want pgx.Identifier
	}{
		{name: "default schema", base: pgx.Identifier{"oracle_sql_samples"}, want: pgx.Identifier{"oracle_sql_texts"}},
		{name: "configured schema", base: pgx.Identifier{"monitoring", "sql_samples"}, want: pgx.Identifier{"monitoring", "oracle_sql_texts"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := siblingIdentifier(tt.base, "oracle_sql_texts")
			if got.Sanitize() != tt.want.Sanitize() {
				t.Fatalf("siblingIdentifier() = %s, want %s", got.Sanitize(), tt.want.Sanitize())
			}
		})
	}
}

func TestSQLPlanSiblingIdentifier(t *testing.T) {
	for _, tt := range []struct {
		name string
		base pgx.Identifier
		want pgx.Identifier
	}{
		{name: "default schema", base: pgx.Identifier{"oracle_sql_samples"}, want: pgx.Identifier{"oracle_sql_plans"}},
		{name: "configured schema", base: pgx.Identifier{"monitoring", "sql_samples"}, want: pgx.Identifier{"monitoring", "oracle_sql_plans"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := siblingIdentifier(tt.base, "oracle_sql_plans")
			if got.Sanitize() != tt.want.Sanitize() {
				t.Fatalf("siblingIdentifier() = %s, want %s", got.Sanitize(), tt.want.Sanitize())
			}
		})
	}
}

func TestCollectSQLTextUpdates(t *testing.T) {
	first := time.Date(2026, 7, 17, 8, 0, 0, 0, time.UTC)
	second := first.Add(time.Minute)
	lastReference := second.Add(time.Minute)
	oldText := "select old from dual"
	newText := "select new from dual"
	sqlID := "abc123"
	previousSQLID := "previous123"
	blockingSQLID := "blocking123"
	topLevelSQLID := "top123"

	texts, references := collectSQLTextUpdates(collector.PerformanceSamples{
		SQL: []collector.SQLSample{
			{CollectedAt: second, Database: "DB1", SQLID: sqlID, SQLFullText: &newText},
			{CollectedAt: first, Database: "DB1", SQLID: sqlID, SQLFullText: &oldText},
		},
		Sessions: []collector.SessionSample{
			{CollectedAt: lastReference, Database: "DB1", SQLID: &sqlID, PrevSQLID: &previousSQLID},
		},
		BlockingSessions: []collector.BlockingSessionSample{
			{CollectedAt: second, Database: "DB1", SQLID: &sqlID, BlockingSQLID: &blockingSQLID},
		},
		DatabaseActivity: []collector.DatabaseActivitySample{
			{CollectedAt: second, Database: "DB1", SQLID: &sqlID, TopLevelSQLID: &topLevelSQLID},
		},
	})

	key := sqlTextKey{database: "DB1", sqlID: sqlID}
	record, ok := texts[key]
	if !ok {
		t.Fatal("expected SQL text record")
	}
	if record.fullText != newText || !record.firstSeen.Equal(first) || !record.lastSeen.Equal(second) {
		t.Fatalf("unexpected SQL text record: %+v", record)
	}
	if got := references[key]; !got.Equal(lastReference) {
		t.Fatalf("latest SQL reference = %s, want %s", got, lastReference)
	}
	for _, referencedSQLID := range []string{previousSQLID, blockingSQLID, topLevelSQLID} {
		if _, ok := references[sqlTextKey{database: "DB1", sqlID: referencedSQLID}]; !ok {
			t.Fatalf("expected reference for SQL ID %s", referencedSQLID)
		}
	}
}

func TestCollectSQLCursorMetadata(t *testing.T) {
	first := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	last := first.Add(time.Hour)
	childNumber := int64(2)
	planHashValue := int64(987654321)
	oldSchema := "OLD_OWNER"
	newSchema := "APP_OWNER"
	module := "JDBC Thin Client"

	metadata := collectSQLCursorMetadata([]collector.SQLSample{
		{
			CollectedAt: first, Database: "DB1", InstID: 1, SQLID: "abc123",
			ChildNumber: &childNumber, PlanHashValue: &planHashValue,
			ParsingSchemaName: &oldSchema,
		},
		{
			CollectedAt: last, Database: "DB1", InstID: 1, SQLID: "abc123",
			ChildNumber: &childNumber, PlanHashValue: &planHashValue,
			ParsingSchemaName: &newSchema, Module: &module,
		},
		{CollectedAt: last, Database: "DB1", InstID: 1, SQLID: "missing-cursor-identity"},
	})

	if len(metadata) != 1 {
		t.Fatalf("metadata rows = %d, want 1", len(metadata))
	}
	key := sqlCursorMetadataKey{
		database: "DB1", instID: 1, sqlID: "abc123",
		childNumber: childNumber, planHashValue: planHashValue,
	}
	sample, ok := metadata[key]
	if !ok {
		t.Fatal("expected SQL cursor metadata row")
	}
	if !sample.CollectedAt.Equal(last) || sample.ParsingSchemaName == nil ||
		*sample.ParsingSchemaName != newSchema || sample.Module == nil || *sample.Module != module {
		t.Fatalf("unexpected latest SQL cursor metadata: %+v", sample)
	}
}

func TestCollectSQLPlanReferences(t *testing.T) {
	first := time.Date(2026, 7, 17, 8, 0, 0, 0, time.UTC)
	last := first.Add(time.Minute)
	child := int64(2)
	planHash := int64(12345)
	zeroPlanHash := int64(0)
	references := collectSQLPlanReferences([]collector.SQLSample{
		{CollectedAt: first, Database: "DB1", InstID: 1, SQLID: "sql1", ChildNumber: &child, PlanHashValue: &planHash},
		{CollectedAt: last, Database: "DB1", InstID: 1, SQLID: "sql1", ChildNumber: &child, PlanHashValue: &planHash},
		{CollectedAt: last, Database: "DB1", InstID: 1, SQLID: "missing-child", PlanHashValue: &planHash},
		{CollectedAt: last, Database: "DB1", InstID: 1, SQLID: "zero-plan", ChildNumber: &child, PlanHashValue: &zeroPlanHash},
	})
	if len(references) != 1 {
		t.Fatalf("references = %d, want 1", len(references))
	}
	key := sqlPlanReferenceKey{database: "DB1", instID: 1, sqlID: "sql1", childNumber: child, planHashValue: planHash}
	if got := references[key]; !got.Equal(last) {
		t.Fatalf("latest plan reference = %s, want %s", got, last)
	}
}

// TestHARMProblemKeySeparatesIncidentsPostgreSQL covers the identity change:
// two ORA-00600 failures with different problem keys on the same instance are
// distinct Oracle bugs and must not collapse into one incident, while repeats
// of the same problem key must still group.
func TestHARMProblemKeySeparatesIncidentsPostgreSQL(t *testing.T) {
	url := os.Getenv("HARRY_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("HARRY_POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	sink, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), collector.PostgreSQLConfig{URL: url}, 0)
	if err != nil {
		t.Fatalf("create PostgreSQL sink: %v", err)
	}
	defer sink.Close()

	const database = "HARM_PROBLEM_KEY_INTEGRATION_TEST"
	cleanup := func() {
		for _, query := range []string{
			"delete from " + sink.diagnosticEventsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.harmHistoryTable.Sanitize() + " where incident_id in (select incident_id from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1)",
			"delete from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.diagnosticCheckpointTable.Sanitize() + " where source_database = $1",
		} {
			if _, err := sink.pool.Exec(context.Background(), query, database); err != nil {
				t.Errorf("clean up HARM problem key data: %v", err)
			}
		}
	}
	cleanup()
	defer cleanup()

	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	problemKey := func(value string) *string { return &value }
	event := func(id string, offset time.Duration, key *string) collector.DiagnosticAlertEvent {
		return collector.DiagnosticAlertEvent{
			EventID: id, EventTime: base.Add(offset), CollectedAt: base.Add(time.Minute),
			Database: database, InstID: 1, RecordID: 1, ORACode: "ORA-00600",
			ProblemKey: key, MessageText: "ORA-00600: " + id,
			Faults: []collector.DiagnosticFault{{ORACode: "ORA-00600"}},
		}
	}
	if err := sink.WriteSamples(ctx, collector.SampleBatch{
		DiagnosticEvents: []collector.DiagnosticAlertEvent{
			event("kdsgrp1-a", 0, problemKey("ORA 600 [kdsgrp1]")),
			event("kdsgrp1-b", time.Second, problemKey("ORA 600 [kdsgrp1]")),
			event("ktspgfblk3-a", 2*time.Second, problemKey("ORA 600 [ktspgfblk3]")),
		},
	}, collector.ScrapeSummary{}); err != nil {
		t.Fatalf("write HARM problem key samples: %v", err)
	}

	rows, err := sink.pool.Query(ctx, "select problem_key, occurrence_count from "+
		sink.harmIncidentsTable.Sanitize()+" where source_database = $1 and problem_key is not null order by problem_key", database)
	if err != nil {
		t.Fatalf("read HARM incidents: %v", err)
	}
	defer rows.Close()
	occurrences := map[string]int64{}
	for rows.Next() {
		var key string
		var count int64
		if err := rows.Scan(&key, &count); err != nil {
			t.Fatalf("scan HARM incident: %v", err)
		}
		occurrences[key] = count
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read HARM incidents: %v", err)
	}

	if len(occurrences) != 2 {
		t.Fatalf("expected one incident per problem key, got %d: %v", len(occurrences), occurrences)
	}
	if got := occurrences["ORA 600 [kdsgrp1]"]; got != 2 {
		t.Fatalf("repeated problem key must group: occurrence_count = %d, want 2", got)
	}
	if got := occurrences["ORA 600 [ktspgfblk3]"]; got != 1 {
		t.Fatalf("distinct problem key must open its own incident: occurrence_count = %d, want 1", got)
	}
}

// TestHARMShortAndLongORACodesStaySeparatePostgreSQL covers the two things
// Oracle alert logs do that previously collapsed or vanished: it writes the
// same fault as both ORA-600 and ORA-00600, and it repeats one fault many
// times while an unrelated one appears in between.
func TestHARMShortAndLongORACodesStaySeparatePostgreSQL(t *testing.T) {
	url := os.Getenv("HARRY_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("HARRY_POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	sink, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), collector.PostgreSQLConfig{URL: url}, 0)
	if err != nil {
		t.Fatalf("create PostgreSQL sink: %v", err)
	}
	defer sink.Close()

	const database = "HARM_ORA_CODE_INTEGRATION_TEST"
	cleanup := func() {
		for _, query := range []string{
			"delete from " + sink.diagnosticEventsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.harmHistoryTable.Sanitize() + " where incident_id in (select incident_id from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1)",
			"delete from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.diagnosticCheckpointTable.Sanitize() + " where source_database = $1",
		} {
			if _, err := sink.pool.Exec(context.Background(), query, database); err != nil {
				t.Errorf("clean up HARM ORA code data: %v", err)
			}
		}
	}
	cleanup()
	defer cleanup()

	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	signature := func(value string) *string {
		if value == "" {
			return nil
		}
		return &value
	}
	var events []collector.DiagnosticAlertEvent
	add := func(id, oraCode, faultSignature, message string, offset time.Duration) {
		events = append(events, collector.DiagnosticAlertEvent{
			EventID: id, EventTime: base.Add(offset), CollectedAt: base.Add(time.Minute),
			Database: database, InstID: 1, RecordID: int64(len(events) + 1),
			ORACode: oraCode, FaultSignature: signature(faultSignature), MessageText: message,
			Faults: []collector.DiagnosticFault{{ORACode: oraCode, FaultSignature: faultSignature}},
		})
	}
	// A storm of one fault, logged in the short form, with an unrelated fault
	// interleaved, plus the same fault logged in the canonical five-digit form
	// and a same-code fault carrying a bracketed tail.
	for i := 0; i < 5; i++ {
		add(fmt.Sprintf("short-%d", i), "ORA-600", "", "ORA-600 fuck you", time.Duration(i)*time.Second)
	}
	add("unrelated", "ORA-7445", "", "ORA-7445 FUCK YOU MORE", 5*time.Second)
	add("long", "ORA-00600", "", "ORA-00600 fuck you", 6*time.Second)
	add("tailed", "ORA-600", "sigsev", "ORA-600 fuck you [sigsev] [stack]", 7*time.Second)

	if err := sink.WriteSamples(ctx, collector.SampleBatch{DiagnosticEvents: events},
		collector.ScrapeSummary{}); err != nil {
		t.Fatalf("write HARM ORA code samples: %v", err)
	}

	rows, err := sink.pool.Query(ctx, "select ora_code, coalesce(fault_signature, ''), occurrence_count from "+
		sink.harmIncidentsTable.Sanitize()+" where source_database = $1 order by ora_code, 2", database)
	if err != nil {
		t.Fatalf("read HARM incidents: %v", err)
	}
	defer rows.Close()
	type identity struct{ oraCode, faultSignature string }
	got := map[identity]int64{}
	for rows.Next() {
		var key identity
		var count int64
		if err := rows.Scan(&key.oraCode, &key.faultSignature, &count); err != nil {
			t.Fatalf("scan HARM incident: %v", err)
		}
		got[key] = count
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read HARM incidents: %v", err)
	}

	want := map[identity]int64{
		{"ORA-600", ""}:       5, // the storm groups into one incident
		{"ORA-7445", ""}:      1, // unrelated fault stays independent
		{"ORA-00600", ""}:     1, // short and canonical forms are not merged
		{"ORA-600", "sigsev"}: 1, // the bracketed tail is its own fault
	}
	if len(got) != len(want) {
		t.Fatalf("expected %d incidents, got %d: %v", len(want), len(got), got)
	}
	for key, count := range want {
		if got[key] != count {
			t.Fatalf("incident %v occurrence_count = %d, want %d (all: %v)", key, got[key], count, got)
		}
	}
}

// TestHARMCascadeOpensOneIncidentPerFaultPostgreSQL covers the many-to-many
// model: a single alert-log entry that reports a wrapper and its cause must
// open an incident for each, and the one event row must be evidence for both.
func TestHARMCascadeOpensOneIncidentPerFaultPostgreSQL(t *testing.T) {
	url := os.Getenv("HARRY_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("HARRY_POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	sink, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), collector.PostgreSQLConfig{URL: url}, 0)
	if err != nil {
		t.Fatalf("create PostgreSQL sink: %v", err)
	}
	defer sink.Close()

	const database = "HARM_CASCADE_INTEGRATION_TEST"
	cleanup := func() {
		for _, query := range []string{
			"delete from " + sink.harmIncidentEventsTable.Sanitize() + " where incident_id in (select incident_id from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1)",
			"delete from " + sink.diagnosticEventsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.harmHistoryTable.Sanitize() + " where incident_id in (select incident_id from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1)",
			"delete from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.diagnosticCheckpointTable.Sanitize() + " where source_database = $1",
		} {
			if _, err := sink.pool.Exec(context.Background(), query, database); err != nil {
				t.Errorf("clean up HARM cascade data: %v", err)
			}
		}
	}
	cleanup()
	defer cleanup()

	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	message := "ORA-00604: error occurred at recursive SQL level 1\n" +
		"ORA-01653: unable to extend table SCOTT.EMP by 128 in tablespace USERS"
	cascade := func(id string, offset time.Duration) collector.DiagnosticAlertEvent {
		return collector.DiagnosticAlertEvent{
			EventID: id, EventTime: base.Add(offset), CollectedAt: base.Add(time.Minute),
			Database: database, InstID: 1, RecordID: 1, ORACode: "ORA-00604",
			MessageText: message,
			Faults: []collector.DiagnosticFault{
				{ORACode: "ORA-00604"},
				{ORACode: "ORA-01653"},
			},
		}
	}
	if err := sink.WriteSamples(ctx, collector.SampleBatch{
		DiagnosticEvents: []collector.DiagnosticAlertEvent{cascade("cascade-1", 0), cascade("cascade-2", time.Second)},
	}, collector.ScrapeSummary{}); err != nil {
		t.Fatalf("write HARM cascade samples: %v", err)
	}

	rows, err := sink.pool.Query(ctx, "select ora_code, occurrence_count from "+
		sink.harmIncidentsTable.Sanitize()+" where source_database = $1 order by ora_code", database)
	if err != nil {
		t.Fatalf("read HARM incidents: %v", err)
	}
	defer rows.Close()
	occurrences := map[string]int64{}
	for rows.Next() {
		var oraCode string
		var count int64
		if err := rows.Scan(&oraCode, &count); err != nil {
			t.Fatalf("scan HARM incident: %v", err)
		}
		occurrences[oraCode] = count
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read HARM incidents: %v", err)
	}
	if len(occurrences) != 2 || occurrences["ORA-00604"] != 2 || occurrences["ORA-01653"] != 2 {
		t.Fatalf("cascade must open one incident per fault, each seen twice: %v", occurrences)
	}

	// Each event row is evidence for both incidents.
	var links int64
	if err := sink.pool.QueryRow(ctx, "select count(*) from "+sink.harmIncidentEventsTable.Sanitize()+
		" l join "+sink.harmIncidentsTable.Sanitize()+" i on i.incident_id = l.incident_id"+
		" where i.source_database = $1", database).Scan(&links); err != nil {
		t.Fatalf("count incident links: %v", err)
	}
	if links != 4 {
		t.Fatalf("expected 4 evidence links for 2 events over 2 incidents, got %d", links)
	}

	// The legacy column still names the primary incident, so queries written
	// against it keep working.
	var primary string
	if err := sink.pool.QueryRow(ctx, "select i.ora_code from "+sink.diagnosticEventsTable.Sanitize()+
		" e join "+sink.harmIncidentsTable.Sanitize()+" i on i.incident_id = e.incident_id"+
		" where e.source_database = $1 and e.event_id = $2", database, "cascade-1").Scan(&primary); err != nil {
		t.Fatalf("read primary incident: %v", err)
	}
	if primary != "ORA-00604" {
		t.Fatalf("primary incident ora_code = %q, want ORA-00604", primary)
	}
}

func TestGrafanaRoleGrantsDDL(t *testing.T) {
	sqlSamples := pgx.Identifier{"monitoring", "oracle_sql_samples"}
	sink := &Sink{
		currentSchema:           "monitoring",
		ownerRole:               "harry_monitoring",
		samplesTable:            pgx.Identifier{"monitoring", "oracle_metric_samples"},
		sqlSamplesTable:         sqlSamples,
		harmIncidentsTable:      siblingIdentifier(sqlSamples, "harm_incidents"),
		harmHistoryTable:        siblingIdentifier(sqlSamples, "harm_incident_history"),
		harmIncidentEventsTable: siblingIdentifier(sqlSamples, "harm_incident_events"),
	}
	ddl := sink.grafanaRoleGrantsDDL("harry_grafana")

	for _, expected := range []string{
		`grant usage on schema "monitoring" to "harry_grafana";`,
		`grant select on all tables in schema "monitoring" to "harry_grafana";`,
		`in schema "monitoring" grant select on tables to "harry_grafana";`,
		// The two action functions are granted by signature. Without this the
		// datasource can read incidents but cannot acknowledge them, because
		// the HARM schema revokes EXECUTE from PUBLIC.
		`grant execute on function "monitoring"."harm_acknowledge_incident"(bigint, bigint, text, text) to "harry_grafana";`,
		`grant execute on function "monitoring"."harm_resolve_incident"(bigint, bigint, text, text) to "harry_grafana";`,
	} {
		if !strings.Contains(ddl, expected) {
			t.Fatalf("grants do not contain %q\ngot:\n%s", expected, ddl)
		}
	}

	// A blanket function grant would hand the datasource anything added later.
	if strings.Contains(ddl, "grant execute on all functions") {
		t.Fatal("grants must name the HARM action functions, not every function")
	}
	for _, forbidden := range []string{"insert", "update", "delete", "truncate"} {
		if strings.Contains(ddl, "grant "+forbidden) {
			t.Fatalf("Grafana role must stay read-only, found %q grant", forbidden)
		}
	}

	// Default privileges need an owner to attach to. Without one the direct
	// grants must still be emitted rather than the whole statement breaking.
	sink.ownerRole = ""
	ddl = sink.grafanaRoleGrantsDDL("harry_grafana")
	if strings.Contains(ddl, "alter default privileges") {
		t.Fatal("default privileges must be skipped when the owner is unknown")
	}
	if !strings.Contains(ddl, `grant execute on function "monitoring"."harm_acknowledge_incident"`) {
		t.Fatal("function grants must still be emitted when the owner is unknown")
	}
}

func TestGrafanaRolePatternRejectsUnsafeNames(t *testing.T) {
	for _, role := range []string{
		"", "harry grafana", `harry";drop table x;--`, "harry-grafana", "1role",
		strings.Repeat("a", 64),
	} {
		if grafanaRolePattern.MatchString(role) {
			t.Fatalf("role %q must be rejected", role)
		}
	}
	for _, role := range []string{"harry_grafana", "grafana", "_g", "g$1"} {
		if !grafanaRolePattern.MatchString(role) {
			t.Fatalf("role %q must be accepted", role)
		}
	}
}

func TestSQLFormatterDDL(t *testing.T) {
	sink := &Sink{sqlTextsTable: pgx.Identifier{"monitoring", "oracle_sql_texts"}}
	ddl := sink.sqlFormatterDDL()

	for _, expected := range []string{
		`create or replace function "monitoring"."harry_format_sql"(sql_text text) returns text`,
		"immutable",
		"strict",
		// Pure presentation helper: it reads no table, so it must not be a
		// definer function, and its search_path is pinned like the HARM ones.
		"set search_path = pg_catalog, pg_temp",
		// Literals are protected by splitting on quotes and rewriting only the
		// fragments that sit outside them.
		"string_to_array(sql_text, '''')",
		"fragment.ord % 2 = 1",
		// A line comment would swallow code once whitespace is collapsed.
		"when strpos(sql_text, '--') > 0 then sql_text",
		// btrim defaults to spaces only, so newlines must be named explicitly.
		"chr(9) || chr(10) || chr(13) || ' '",
	} {
		if !strings.Contains(ddl, expected) {
			t.Fatalf("formatter DDL does not contain %q", expected)
		}
	}
	if strings.Contains(ddl, "security definer") {
		t.Fatal("the SQL formatter reads nothing and must not be a definer function")
	}
	// A lost backreference silently turns the formatter into a keyword deleter.
	if strings.Count(ddl, `\1`) != 2 {
		t.Fatalf("expected two regexp backreferences, found %d", strings.Count(ddl, `\1`))
	}
	for _, r := range ddl {
		if r < 32 && r != '\n' && r != '\t' {
			t.Fatalf("formatter DDL contains control character %q", r)
		}
	}
}

func TestResolvedIncidentRetentionIsDisabledByDefault(t *testing.T) {
	sink := &Sink{}
	deleted, err := sink.deleteExpiredResolvedIncidents(context.Background())
	if err != nil {
		t.Fatalf("disabled retention must be a no-op, got %v", err)
	}
	if deleted != 0 {
		t.Fatalf("disabled retention deleted %d incidents", deleted)
	}
}

func TestResolvedIncidentRetentionPostgreSQL(t *testing.T) {
	url := os.Getenv("HARRY_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("HARRY_POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	sink, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)),
		collector.PostgreSQLConfig{URL: url}, 90*24*time.Hour)
	if err != nil {
		t.Fatalf("create PostgreSQL sink: %v", err)
	}
	defer sink.Close()

	const database = "HARM_RETENTION_INTEGRATION_TEST"
	cleanup := func() {
		for _, query := range []string{
			"delete from " + sink.harmIncidentEventsTable.Sanitize() + " where incident_id in (select incident_id from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1)",
			"delete from " + sink.diagnosticEventsTable.Sanitize() + " where source_database = $1",
			"delete from " + sink.harmHistoryTable.Sanitize() + " where incident_id in (select incident_id from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1)",
			"delete from " + sink.harmIncidentsTable.Sanitize() + " where source_database = $1",
		} {
			if _, err := sink.pool.Exec(context.Background(), query, database); err != nil {
				t.Errorf("clean up HARM retention data: %v", err)
			}
		}
	}
	cleanup()
	defer cleanup()

	insert := fmt.Sprintf(`insert into %s (
		source_database, inst_id, ora_code, first_seen_at, last_seen_at,
		occurrence_count, latest_message, state, resolved_at
	) values ($1, 1, $2, $3, $3, 1, 'text', $4, $5) returning incident_id`,
		sink.harmIncidentsTable.Sanitize())
	old := time.Now().UTC().Add(-200 * 24 * time.Hour)
	recent := time.Now().UTC().Add(-24 * time.Hour)

	add := func(oraCode, state string, resolvedAt any) int64 {
		t.Helper()
		var id int64
		if err := sink.pool.QueryRow(ctx, insert, database, oraCode, old, state, resolvedAt).Scan(&id); err != nil {
			t.Fatalf("seed incident %s: %v", oraCode, err)
		}
		return id
	}
	expired := add("ORA-00600", "RESOLVED", old)
	withEvidence := add("ORA-01652", "RESOLVED", old)
	recentlyResolved := add("ORA-07445", "RESOLVED", recent)
	stillOpen := add("ORA-00060", "OPEN", nil)

	// Evidence still pointing at an incident must protect it from deletion,
	// otherwise the dashboards would join to a row that no longer exists.
	// The link table is partitioned, so its partition is created the same way
	// the write path does rather than by inserting into the parent directly.
	seedEvidence := func() error {
		tx, err := sink.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		if err := ensureDailyPartitions(ctx, tx, sink.harmIncidentEventsTable, []time.Time{old}); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(
			"insert into %s (event_time, event_id, incident_id, ora_code) values ($1, $2, $3, $4)",
			sink.harmIncidentEventsTable.Sanitize()), old, "retention-evidence", withEvidence, "ORA-01652"); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if err := seedEvidence(); err != nil {
		t.Fatalf("seed incident evidence link: %v", err)
	}

	deleted, err := sink.deleteExpiredResolvedIncidents(ctx)
	if err != nil {
		t.Fatalf("delete expired resolved incidents: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted %d incidents, want exactly the one whose evidence had expired", deleted)
	}

	for _, test := range []struct {
		id      int64
		present bool
		reason  string
	}{
		{expired, false, "resolved beyond retention with no surviving evidence"},
		{withEvidence, true, "evidence still references it"},
		{recentlyResolved, true, "resolved within the retention window"},
		{stillOpen, true, "never resolved"},
	} {
		var exists bool
		if err := sink.pool.QueryRow(ctx, fmt.Sprintf(
			"select exists (select 1 from %s where incident_id = $1)",
			sink.harmIncidentsTable.Sanitize()), test.id).Scan(&exists); err != nil {
			t.Fatalf("check incident %d: %v", test.id, err)
		}
		if exists != test.present {
			t.Fatalf("incident %d present = %t, want %t (%s)", test.id, exists, test.present, test.reason)
		}
	}
}
