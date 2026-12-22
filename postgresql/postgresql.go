// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package postgresql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/OneClickDBA/harry-performance-scraper/collector"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Sink struct {
	pool                      *pgxpool.Pool
	logger                    *slog.Logger
	retention                 time.Duration
	harmResolvedRetention     time.Duration
	samplesTable              pgx.Identifier
	sqlSamplesTable           pgx.Identifier
	sqlTextsTable             pgx.Identifier
	sqlCursorMetadataTable    pgx.Identifier
	sqlPlansTable             pgx.Identifier
	sessionSamplesTable       pgx.Identifier
	blockingSessionsTable     pgx.Identifier
	databaseActivityTable     pgx.Identifier
	databaseStatusTable       pgx.Identifier
	instanceTable             pgx.Identifier
	resourceLimitTable        pgx.Identifier
	tablespaceTable           pgx.Identifier
	asmDiskgroupTable         pgx.Identifier
	systemCounterTable        pgx.Identifier
	waitClassTable            pgx.Identifier
	systemMetricTable         pgx.Identifier
	dataGuardDestinationTable pgx.Identifier
	dataGuardLagTable         pgx.Identifier
	dataGuardProcessTable     pgx.Identifier
	scrapeStatusTable         pgx.Identifier
	latestScrapeStatusTable   pgx.Identifier
	runtimeSamplesTable       pgx.Identifier
	latestRuntimeStatusTable  pgx.Identifier
	connectionStateTable      pgx.Identifier
	repositoryIngestTable     pgx.Identifier
	diagnosticEventsTable     pgx.Identifier
	diagnosticCheckpointTable pgx.Identifier
	harmIncidentsTable        pgx.Identifier
	harmIncidentEventsTable   pgx.Identifier
	harmHistoryTable          pgx.Identifier
	currentSchema             string
	ownerRole                 string
	grafanaRole               string
	retentionMu               sync.Mutex
	lastRetentionCleanup      time.Time
	ingestMu                  sync.Mutex
	ingestFlushMu             sync.Mutex
	pendingIngest             map[repositoryIngestKey]repositoryIngestCounts
	lastIngestFlushAttempt    time.Time
	ingestFlushInterval       time.Duration
	runtimeMu                 sync.Mutex
	runtimeFlushInterval      time.Duration
	lastRuntimeFlushAttempt   time.Time
	pendingRuntime            []collector.RuntimeSample
}

const repositoryIngestFlushInterval = 5 * time.Minute
const runtimeTelemetryFlushInterval = time.Minute
const maxPendingRuntimeSamples = 10000
const sqlCursorMetadataDeleteBatchSize = 2000
const sqlCursorMetadataDeleteMaxBatches = 5

// New opens the repository. harmResolvedRetention is passed separately
// because it belongs to the HARM collector's configuration rather than to the
// output section, and zero disables resolved-incident deletion.
func New(
	ctx context.Context,
	logger *slog.Logger,
	cfg collector.PostgreSQLConfig,
	harmResolvedRetention time.Duration,
) (*Sink, error) {
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, errors.New("output.postgresql.url is required")
	}

	poolConfig, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parse postgresql url: %w", err)
	}
	poolConfig.MaxConns = cfg.GetMaxConns()
	poolConfig.MinConns = cfg.GetMinConns()
	poolConfig.MaxConnLifetime = cfg.GetConnMaxLifetime()

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("create postgresql pool: %w", err)
	}

	sqlSamplesTable := identifier(cfg.SQLSamplesTable, "oracle_sql_samples")
	s := &Sink{
		pool:                      pool,
		logger:                    logger,
		retention:                 cfg.GetRetention(),
		harmResolvedRetention:     harmResolvedRetention,
		samplesTable:              identifier(cfg.SamplesTable, "oracle_metric_samples"),
		sqlSamplesTable:           sqlSamplesTable,
		sqlTextsTable:             siblingIdentifier(sqlSamplesTable, "oracle_sql_texts"),
		sqlCursorMetadataTable:    siblingIdentifier(sqlSamplesTable, "oracle_sql_cursor_metadata"),
		sqlPlansTable:             siblingIdentifier(sqlSamplesTable, "oracle_sql_plans"),
		sessionSamplesTable:       identifier(cfg.SessionSamplesTable, "oracle_session_samples"),
		blockingSessionsTable:     identifier(cfg.BlockingSessionsTable, "oracle_blocking_session_samples"),
		databaseActivityTable:     identifier(cfg.DatabaseActivityTable, "oracle_database_activity_samples"),
		databaseStatusTable:       siblingIdentifier(sqlSamplesTable, "oracle_database_status_samples"),
		instanceTable:             siblingIdentifier(sqlSamplesTable, "oracle_instance_samples"),
		resourceLimitTable:        siblingIdentifier(sqlSamplesTable, "oracle_resource_limit_samples"),
		tablespaceTable:           siblingIdentifier(sqlSamplesTable, "oracle_tablespace_samples"),
		asmDiskgroupTable:         siblingIdentifier(sqlSamplesTable, "oracle_asm_diskgroup_samples"),
		systemCounterTable:        siblingIdentifier(sqlSamplesTable, "oracle_system_counter_samples"),
		waitClassTable:            siblingIdentifier(sqlSamplesTable, "oracle_wait_class_samples"),
		systemMetricTable:         siblingIdentifier(sqlSamplesTable, "oracle_system_metric_samples"),
		dataGuardDestinationTable: siblingIdentifier(sqlSamplesTable, "oracle_dataguard_destination_samples"),
		dataGuardLagTable:         siblingIdentifier(sqlSamplesTable, "oracle_dataguard_lag_samples"),
		dataGuardProcessTable:     siblingIdentifier(sqlSamplesTable, "oracle_dataguard_process_samples"),
		scrapeStatusTable:         siblingIdentifier(sqlSamplesTable, "oracle_scrape_status"),
		latestScrapeStatusTable:   siblingIdentifier(sqlSamplesTable, "oracle_latest_scrape_status"),
		runtimeSamplesTable:       siblingIdentifier(sqlSamplesTable, "harry_runtime_samples"),
		latestRuntimeStatusTable:  siblingIdentifier(sqlSamplesTable, "harry_latest_runtime_status"),
		connectionStateTable:      siblingIdentifier(sqlSamplesTable, "harry_database_connection_state"),
		repositoryIngestTable:     siblingIdentifier(sqlSamplesTable, "harry_repository_daily_ingest"),
		diagnosticEventsTable:     siblingIdentifier(sqlSamplesTable, "oracle_diagnostic_alert_events"),
		diagnosticCheckpointTable: siblingIdentifier(sqlSamplesTable, "oracle_diagnostic_alert_checkpoints"),
		harmIncidentsTable:        siblingIdentifier(sqlSamplesTable, "harm_incidents"),
		harmIncidentEventsTable:   siblingIdentifier(sqlSamplesTable, "harm_incident_events"),
		harmHistoryTable:          siblingIdentifier(sqlSamplesTable, "harm_incident_history"),
		pendingIngest:             make(map[repositoryIngestKey]repositoryIngestCounts),
		ingestFlushInterval:       repositoryIngestFlushInterval,
		runtimeFlushInterval:      runtimeTelemetryFlushInterval,
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgresql: %w", err)
	}
	// SECURITY DEFINER functions must never depend on the caller's search_path.
	// Resolve unqualified HARM objects to the connection's current schema before
	// creating functions that reference them explicitly.
	var currentSchema string
	if err := pool.QueryRow(ctx, "select current_schema()").Scan(&currentSchema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("resolve PostgreSQL current schema: %w", err)
	}
	s.currentSchema = currentSchema
	s.ownerRole = poolConfig.ConnConfig.User
	s.grafanaRole = cfg.GetGrafanaRole()
	s.diagnosticEventsTable = qualifyIdentifier(s.diagnosticEventsTable, currentSchema)
	s.diagnosticCheckpointTable = qualifyIdentifier(s.diagnosticCheckpointTable, currentSchema)
	s.harmIncidentsTable = qualifyIdentifier(s.harmIncidentsTable, currentSchema)
	s.harmIncidentEventsTable = qualifyIdentifier(s.harmIncidentEventsTable, currentSchema)
	s.harmHistoryTable = qualifyIdentifier(s.harmHistoryTable, currentSchema)
	if cfg.GetAutoMigrate() {
		if err := s.Migrate(ctx); err != nil {
			pool.Close()
			return nil, err
		}
	}
	s.cleanupRetention(ctx)
	return s, nil
}

func qualifyIdentifier(identifier pgx.Identifier, schema string) pgx.Identifier {
	if len(identifier) != 1 {
		return identifier
	}
	return pgx.Identifier{schema, identifier[0]}
}

func (s *Sink) Migrate(ctx context.Context) error {
	samples := s.samplesTable.Sanitize()
	sqlSamples := s.sqlSamplesTable.Sanitize()
	sqlSamplesEnriched := siblingIdentifier(s.sqlSamplesTable, "oracle_sql_samples_enriched").Sanitize()
	sqlTexts := s.sqlTextsTable.Sanitize()
	sqlCursorMetadata := s.sqlCursorMetadataTable.Sanitize()
	sqlPlans := s.sqlPlansTable.Sanitize()
	sessionSamples := s.sessionSamplesTable.Sanitize()
	blockingSessions := s.blockingSessionsTable.Sanitize()
	databaseActivity := s.databaseActivityTable.Sanitize()
	ddl := fmt.Sprintf(`
create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	context text not null,
	metric_name text not null,
	metric_help text not null,
	metric_type text not null,
	value double precision not null,
	labels jsonb not null
) partition by range (collected_at);

create index if not exists oracle_metric_samples_collected_at_idx on %s (collected_at);
create index if not exists oracle_metric_samples_database_context_idx on %s (source_database, context);
create index if not exists oracle_metric_samples_labels_gin_idx on %s using gin (labels);

create table if not exists %s (
	source_database text not null,
	sql_id text not null,
	sql_fulltext text not null,
	first_seen_at timestamptz not null,
	last_text_seen_at timestamptz not null,
	last_referenced_at timestamptz not null,
	primary key (source_database, sql_id)
);

create index if not exists oracle_sql_texts_last_referenced_at_idx on %s (last_referenced_at);

create table if not exists %s (
	source_database text not null,
	inst_id bigint not null,
	sql_id text not null,
	child_number bigint not null,
	plan_hash_value bigint not null,
	parsing_schema_name text,
	module text,
	first_seen_at timestamptz not null,
	last_seen_at timestamptz not null,
	primary key (source_database, inst_id, sql_id, child_number, plan_hash_value)
);

create index if not exists oracle_sql_cursor_metadata_last_seen_at_idx on %s (last_seen_at);

create table if not exists %s (
	source_database text not null,
	inst_id bigint not null,
	sql_id text not null,
	child_number bigint not null,
	plan_hash_value bigint not null,
	plan_line_id bigint not null,
	parent_id bigint,
	depth bigint,
	position bigint,
	operation text not null,
	options text,
	object_owner text,
	object_name text,
	object_type text,
	optimizer text,
	cost bigint,
	cardinality bigint,
	bytes bigint,
	cpu_cost bigint,
	io_cost bigint,
	temp_space bigint,
	partition_start text,
	partition_stop text,
	access_predicates text,
	filter_predicates text,
	first_seen_at timestamptz not null,
	last_seen_at timestamptz not null,
	last_referenced_at timestamptz not null,
	primary key (source_database, inst_id, sql_id, child_number, plan_hash_value, plan_line_id)
);

create index if not exists oracle_sql_plans_sql_id_idx on %s (source_database, sql_id, plan_hash_value);
create index if not exists oracle_sql_plans_last_referenced_at_idx on %s (last_referenced_at);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	sql_id text not null,
	child_number bigint,
	plan_hash_value bigint,
	parsing_schema_name text,
	module text,
	executions bigint,
	elapsed_time_micro bigint,
	cpu_time_micro bigint,
	user_io_wait_micro bigint,
	application_wait_micro bigint,
	concurrency_wait_micro bigint,
	cluster_wait_micro bigint,
	buffer_gets bigint,
	disk_reads bigint,
	direct_writes bigint,
	rows_processed bigint,
	fetches bigint,
	loads bigint,
	invalidations bigint,
	parse_calls bigint,
	last_active_time timestamptz
) partition by range (collected_at);

create index if not exists oracle_sql_samples_collected_at_idx on %s (collected_at);
create index if not exists oracle_sql_samples_sql_id_idx on %s (source_database, sql_id, child_number);
create index if not exists oracle_sql_samples_elapsed_idx on %s (elapsed_time_micro desc);

create or replace view %s as
select
	samples.collected_at,
	samples.source_database,
	samples.inst_id,
	samples.sql_id,
	coalesce(samples.child_number::text, context.child_numbers) as child_number,
	samples.plan_hash_value,
	coalesce(samples.parsing_schema_name, context.parsing_schema_names) as parsing_schema_name,
	coalesce(samples.module, context.modules) as module,
	samples.executions,
	samples.elapsed_time_micro,
	samples.cpu_time_micro,
	samples.user_io_wait_micro,
	samples.application_wait_micro,
	samples.concurrency_wait_micro,
	samples.cluster_wait_micro,
	samples.buffer_gets,
	samples.disk_reads,
	samples.direct_writes,
	samples.rows_processed,
	samples.fetches,
	samples.loads,
	samples.invalidations,
	samples.parse_calls,
	samples.last_active_time
from %s samples
left join (
	select
		source_database,
		inst_id,
		sql_id,
		plan_hash_value,
		string_agg(distinct child_number::text, ', ' order by child_number::text) as child_numbers,
		string_agg(distinct parsing_schema_name, ', ' order by parsing_schema_name)
			filter (where parsing_schema_name is not null) as parsing_schema_names,
		string_agg(distinct module, ', ' order by module)
			filter (where module is not null) as modules
	from %s
	group by source_database, inst_id, sql_id, plan_hash_value
) context
	on context.source_database = samples.source_database
	and context.inst_id = samples.inst_id
	and context.sql_id = samples.sql_id
	and context.plan_hash_value = samples.plan_hash_value;

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	sid bigint not null,
	serial_number bigint,
	username text,
	status text,
	sql_id text,
	sql_child_number bigint,
	prev_sql_id text,
	event text,
	wait_class text,
	state text,
	seconds_in_wait bigint,
	blocking_instance bigint,
	blocking_session bigint,
	machine text,
	program text,
	module text,
	action text,
	service_name text,
	logon_time timestamptz
) partition by range (collected_at);

create index if not exists oracle_session_samples_collected_at_idx on %s (collected_at);
create index if not exists oracle_session_samples_sql_id_idx on %s (source_database, sql_id);
create index if not exists oracle_session_samples_wait_class_idx on %s (source_database, wait_class);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	sid bigint not null,
	serial_number bigint,
	username text,
	sql_id text,
	event text,
	wait_class text,
	blocking_instance bigint,
	blocking_session bigint,
	blocking_username text,
	blocking_sql_id text,
	blocking_event text
) partition by range (collected_at);

create index if not exists oracle_blocking_session_samples_collected_at_idx on %s (collected_at);
create index if not exists oracle_blocking_session_samples_sql_id_idx on %s (source_database, sql_id);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	sample_id bigint not null,
	sample_time timestamptz not null,
	inst_id bigint not null,
	session_id bigint not null,
	session_serial_number bigint,
	session_serial_number_key bigint generated always as (coalesce(session_serial_number, -1)) stored,
	session_type text,
	user_id bigint,
	sql_id text,
	sql_child_number bigint,
	sql_exec_id bigint,
	sql_exec_start timestamptz,
	top_level_sql_id text,
	session_state text,
	event text,
	wait_class text,
	wait_time_micro bigint,
	time_waited_micro bigint,
	blocking_session bigint,
	blocking_session_serial_number bigint,
	blocking_inst_id bigint,
	current_object_id bigint,
	current_file_number bigint,
	current_block_number bigint,
	program text,
	module text,
	action text,
	machine text,
	pga_allocated bigint,
	temp_space_allocated bigint,
	con_id bigint,
	sample_source text not null,
	sample_duration_micro bigint not null,
	sql_plan_hash_value bigint,
	sql_full_plan_hash_value bigint,
	sql_plan_line_id bigint,
	service_hash bigint,
	service_name text,
	client_identifier text
) partition by range (sample_time);

create unique index if not exists oracle_database_activity_samples_unique_idx on %s (sample_time, source_database, inst_id, sample_id, session_id, session_serial_number_key);
create index if not exists oracle_database_activity_samples_sample_time_idx on %s (sample_time);
create index if not exists oracle_database_activity_samples_sql_id_idx on %s (source_database, sql_id, sample_time);
create index if not exists oracle_database_activity_samples_wait_class_idx on %s (source_database, wait_class, sample_time);

alter table %s add column if not exists sample_source text not null default 'LEGACY';
alter table %s add column if not exists sample_duration_micro bigint not null default 2000000;
alter table %s add column if not exists sql_plan_hash_value bigint;
alter table %s add column if not exists sql_full_plan_hash_value bigint;
alter table %s add column if not exists sql_plan_line_id bigint;
alter table %s add column if not exists service_hash bigint;
alter table %s add column if not exists service_name text;
alter table %s add column if not exists client_identifier text;
create index if not exists oracle_database_activity_samples_source_idx on %s (source_database, sample_source, sample_time);
`, samples, samples, samples, samples,
		sqlTexts, sqlTexts,
		sqlCursorMetadata, sqlCursorMetadata,
		sqlPlans, sqlPlans, sqlPlans,
		sqlSamples, sqlSamples, sqlSamples, sqlSamples,
		sqlSamplesEnriched, sqlSamples, sqlCursorMetadata,
		sessionSamples, sessionSamples, sessionSamples, sessionSamples,
		blockingSessions, blockingSessions, blockingSessions,
		databaseActivity, databaseActivity, databaseActivity, databaseActivity, databaseActivity,
		databaseActivity, databaseActivity, databaseActivity, databaseActivity, databaseActivity,
		databaseActivity, databaseActivity, databaseActivity, databaseActivity)

	if _, err := s.pool.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("migrate postgresql schema: %w", err)
	}
	if err := s.migrateRepositoryIngestSchema(ctx); err != nil {
		return err
	}
	if err := s.migrateOperationalSchema(ctx); err != nil {
		return err
	}
	if err := s.migrateRuntimeSchema(ctx); err != nil {
		return err
	}
	if err := s.migrateConnectionStateSchema(ctx); err != nil {
		return err
	}
	if err := s.migrateHARMSchema(ctx); err != nil {
		return err
	}
	s.migrateSQLFormatter(ctx)
	return s.grantGrafanaRole(ctx)
}

// migrateSQLFormatter installs the presentation-only SQL formatter.
//
// A failure is logged and tolerated on purpose: the formatter exists so a
// dashboard can render Oracle SQL readably, and a scraper that collects data
// is worth more than a panel that pretty-prints. Collection must not stop
// because a cosmetic helper could not be created.
func (s *Sink) migrateSQLFormatter(ctx context.Context) {
	if _, err := s.pool.Exec(ctx, s.sqlFormatterDDL()); err != nil {
		s.logger.Warn("Unable to create the SQL text formatter; dashboards will show unformatted SQL",
			"error", err)
	}
}

// sqlFormatterDDL builds a pure function that reformats Oracle SQL for display.
//
// It is not a parser. It breaks the statement before major clauses and indents
// the connectives, which is what makes a GV$SQLSTATS one-liner readable. Two
// properties matter more than completeness:
//
//   - String literals are never touched. The text is split on single quotes and
//     only the fragments at odd positions, which sit outside literals, are
//     rewritten. Without this a literal containing the word "and" would be torn
//     across lines and the displayed statement would no longer be the real one.
//   - A statement containing a line comment is returned untouched, because
//     collapsing whitespace would let "--" swallow the code after it.
//
// The stored text in oracle_sql_texts is never modified; this only affects how
// a panel renders it.
func (s *Sink) sqlFormatterDDL() string {
	formatter := siblingIdentifier(s.sqlTextsTable, "harry_format_sql").Sanitize()
	const majorClauses = "with|select|from|where|group by|order by|having|" +
		"union all|union|minus|intersect|connect by|start with|" +
		"left join|right join|full join|inner join|cross join|join|" +
		"values|set|returning|fetch first"
	const connectives = "and|or|on|when|else"
	return fmt.Sprintf(`
create or replace function %s(sql_text text) returns text
language sql
immutable
strict
parallel safe
set search_path = pg_catalog, pg_temp
as $function$
	select case
		when strpos(sql_text, '--') > 0 then sql_text
		else coalesce(btrim(
			(
			select string_agg(
				case when fragment.ord %% 2 = 1 then
					regexp_replace(
						regexp_replace(
							regexp_replace(fragment.part, '[[:space:]]+', ' ', 'g'),
							'[[:space:]]*\m(%s)\M[[:space:]]*',
							chr(10) || '\1 ', 'gi'),
						'[[:space:]]*\m(%s)\M[[:space:]]*',
						chr(10) || '  \1 ', 'gi')
				else fragment.part end,
				'''' order by fragment.ord)
			from unnest(string_to_array(sql_text, '''')) with ordinality as fragment(part, ord)
			),
			chr(9) || chr(10) || chr(13) || ' '
		), sql_text)
	end
$function$;
`, formatter, majorClauses, connectives)
}

// grafanaRolePattern is deliberately stricter than PostgreSQL identifier rules.
// The role name comes from configuration and is interpolated into GRANT
// statements, so anything exotic is rejected rather than quoted and hoped for.
var grafanaRolePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]{0,62}$`)

// grantGrafanaRole reapplies the privileges the Grafana datasource needs.
//
// The HARM action functions revoke EXECUTE from PUBLIC, which is correct, but
// it means something has to grant it back. Leaving that to a one-time manual
// step is how a datasource ends up able to read incidents and unable to
// acknowledge them, with nothing in the scraper aware of the mismatch. Running
// it on every migration also covers tables added by a later release.
//
// Nothing happens unless output.postgresql.grafanaRole is set. When it is set,
// a failure is an error: a configured expectation that cannot be met should be
// loud, not silently skipped.
func (s *Sink) grantGrafanaRole(ctx context.Context) error {
	role := s.grafanaRole
	if role == "" {
		return nil
	}
	if !grafanaRolePattern.MatchString(role) {
		return fmt.Errorf("output.postgresql.grafanaRole %q must match %s",
			role, grafanaRolePattern.String())
	}

	var exists bool
	if err := s.pool.QueryRow(ctx,
		"select exists (select 1 from pg_roles where rolname = $1)", role).Scan(&exists); err != nil {
		return fmt.Errorf("check PostgreSQL role %q: %w", role, err)
	}
	if !exists {
		return fmt.Errorf("output.postgresql.grafanaRole %q does not exist in PostgreSQL; "+
			"create it before starting Harry", role)
	}

	if _, err := s.pool.Exec(ctx, s.grafanaRoleGrantsDDL(role)); err != nil {
		return fmt.Errorf("grant repository access to PostgreSQL role %q: %w", role, err)
	}
	s.logger.Info("Applied PostgreSQL grants for the Grafana datasource role",
		"role", role, "schemas", strings.Join(s.repositorySchemas(), ","))
	return nil
}

// repositorySchemas lists every schema holding Harry objects. Table names may
// carry their own schema, and anything unqualified lives in the schema the
// scraper connected to.
func (s *Sink) repositorySchemas() []string {
	seen := map[string]struct{}{}
	schemas := make([]string, 0, 2)
	add := func(schema string) {
		if schema == "" {
			return
		}
		if _, ok := seen[schema]; ok {
			return
		}
		seen[schema] = struct{}{}
		schemas = append(schemas, schema)
	}
	add(s.currentSchema)
	for _, table := range s.partitionedTables() {
		if len(table) > 1 {
			add(table[0])
		}
	}
	for _, table := range []pgx.Identifier{
		s.harmIncidentsTable, s.harmHistoryTable, s.harmIncidentEventsTable,
		s.diagnosticCheckpointTable, s.latestScrapeStatusTable, s.latestRuntimeStatusTable,
		s.connectionStateTable, s.sqlTextsTable, s.sqlPlansTable, s.sqlCursorMetadataTable,
	} {
		if len(table) > 1 {
			add(table[0])
		}
	}
	return schemas
}

func (s *Sink) grafanaRoleGrantsDDL(role string) string {
	grantee := pgx.Identifier{role}.Sanitize()
	var statements []string
	for _, schema := range s.repositorySchemas() {
		qualified := pgx.Identifier{schema}.Sanitize()
		statements = append(statements,
			fmt.Sprintf("grant usage on schema %s to %s;", qualified, grantee),
			// Read access covers partitions implicitly: PostgreSQL checks the
			// table named in the query, not the partition it routes to.
			fmt.Sprintf("grant select on all tables in schema %s to %s;", qualified, grantee),
		)
		// Tables created by a later release are covered only when the owner is
		// known, which it always is for a normal connection string.
		if s.ownerRole != "" {
			statements = append(statements, fmt.Sprintf(
				"alter default privileges for role %s in schema %s grant select on tables to %s;",
				pgx.Identifier{s.ownerRole}.Sanitize(), qualified, grantee))
		}
	}
	// Only the two HARM action functions are granted, by signature. A blanket
	// grant on all functions would hand the datasource anything added later.
	for _, function := range []pgx.Identifier{
		siblingIdentifier(s.harmIncidentsTable, "harm_acknowledge_incident"),
		siblingIdentifier(s.harmIncidentsTable, "harm_resolve_incident"),
	} {
		statements = append(statements, fmt.Sprintf(
			"grant execute on function %s(bigint, bigint, text, text) to %s;",
			function.Sanitize(), grantee))
	}
	return strings.Join(statements, "\n")
}

func (s *Sink) migrateHARMSchema(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, s.harmSchemaDDL()); err != nil {
		return fmt.Errorf("migrate PostgreSQL HARM schema: %w", err)
	}
	return nil
}

func (s *Sink) harmSchemaDDL() string {
	events := s.diagnosticEventsTable.Sanitize()
	checkpoints := s.diagnosticCheckpointTable.Sanitize()
	incidents := s.harmIncidentsTable.Sanitize()
	history := s.harmHistoryTable.Sanitize()
	incidentEvents := s.harmIncidentEventsTable.Sanitize()
	acknowledge := siblingIdentifier(s.harmIncidentsTable, "harm_acknowledge_incident").Sanitize()
	resolve := siblingIdentifier(s.harmIncidentsTable, "harm_resolve_incident").Sanitize()
	// Identity gained problem_key and then fault_signature. "create index if
	// not exists" would keep an existing index with the old definition, so each
	// superseded name is dropped before the replacement is created.
	supersededIdentityIndexes := strings.Join([]string{
		"drop index if exists " + siblingIdentifier(
			s.harmIncidentsTable, "harm_incidents_one_unresolved_key_idx").Sanitize() + ";",
		"drop index if exists " + siblingIdentifier(
			s.harmIncidentsTable, "harm_incidents_unresolved_identity_idx").Sanitize() + ";",
	}, "\n")
	return fmt.Sprintf(`
create table if not exists %s (
	event_time timestamptz not null,
	event_id text not null,
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	con_id bigint,
	container_name text,
	record_id bigint not null,
	ora_code text not null,
	message_type bigint,
	message_level bigint,
	message_id text,
	problem_key text,
	fault_signature text,
	message_text text not null,
	incident_id bigint,
	primary key (event_time, event_id)
) partition by range (event_time);
alter table %s add column if not exists fault_signature text;

create index if not exists oracle_diagnostic_alert_events_database_time_idx
	on %s (source_database, event_time desc);
create index if not exists oracle_diagnostic_alert_events_incident_idx
	on %s (incident_id, event_time desc);

create table if not exists %s (
	incident_id bigint generated always as identity primary key,
	source_database text not null,
	inst_id bigint not null,
	con_id bigint,
	container_name text,
	ora_code text not null,
	problem_key text,
	fault_signature text,
	first_seen_at timestamptz not null,
	last_seen_at timestamptz not null,
	occurrence_count bigint not null default 1,
	latest_message text not null,
	state text not null default 'OPEN' check (state in ('OPEN', 'ACKNOWLEDGED', 'RESOLVED')),
	acknowledged_at timestamptz,
	acknowledged_by_user_id bigint,
	acknowledged_by_login text,
	resolved_at timestamptz,
	resolved_by_user_id bigint,
	resolved_by_login text,
	updated_at timestamptz not null default current_timestamp
);

alter table %s add column if not exists fault_signature text;

%s
create unique index if not exists harm_incidents_active_identity_idx
	on %s (source_database, inst_id, coalesce(con_id, -1), ora_code,
		coalesce(problem_key, ''), coalesce(fault_signature, ''))
	where state in ('OPEN', 'ACKNOWLEDGED');
create index if not exists harm_incidents_state_last_seen_idx
	on %s (state, last_seen_at desc);

create table if not exists %s (
	transition_id bigint generated always as identity primary key,
	incident_id bigint not null references %s (incident_id),
	action text not null check (action in ('OPENED', 'ACKNOWLEDGED', 'RESOLVED')),
	transitioned_at timestamptz not null default current_timestamp,
	claimed_grafana_user_id bigint,
	claimed_grafana_login text,
	database_session_user text not null default session_user,
	from_state text,
	to_state text not null
);

create index if not exists harm_incident_history_incident_idx
	on %s (incident_id, transitioned_at);

-- One alert-log entry can report a cascade of unrelated errors, so evidence
-- links to incidents many-to-many. The event row stays a faithful copy of what
-- Oracle wrote; this table records which incidents it is evidence for.
create table if not exists %s (
	event_time timestamptz not null,
	event_id text not null,
	incident_id bigint not null,
	ora_code text not null,
	fault_signature text,
	primary key (event_time, event_id, incident_id)
) partition by range (event_time);

create index if not exists harm_incident_events_incident_idx
	on %s (incident_id, event_time desc);

create table if not exists %s (
	source_database text primary key,
	scanned_through timestamptz not null,
	updated_at timestamptz not null
);

create or replace function %s(
	p_incident_id bigint,
	p_grafana_user_id bigint,
	p_grafana_login text,
	p_confirmation text
) returns table (outcome text, result_incident_id bigint, result_state text)
language plpgsql
security definer
set search_path = pg_catalog, pg_temp
as $function$
declare
	v_state text;
begin
	select i.state into v_state
	from %s i
	where i.incident_id = p_incident_id
	for update;
	if not found then
		return query select 'NOT_FOUND'::text, p_incident_id, null::text;
		return;
	end if;
	if p_confirmation is distinct from 'ACKNOWLEDGE' then
		return query select 'CONFIRMATION_REQUIRED'::text, p_incident_id, v_state;
		return;
	end if;
	if v_state = 'RESOLVED' then
		return query select 'ALREADY_RESOLVED'::text, p_incident_id, v_state;
		return;
	end if;
	if v_state = 'ACKNOWLEDGED' then
		return query select 'ALREADY_ACKNOWLEDGED'::text, p_incident_id, v_state;
		return;
	end if;
	update %s
	set state = 'ACKNOWLEDGED', acknowledged_at = current_timestamp,
		acknowledged_by_user_id = p_grafana_user_id,
		acknowledged_by_login = left(p_grafana_login, 320), updated_at = current_timestamp
	where incident_id = p_incident_id;
	insert into %s (incident_id, action, claimed_grafana_user_id,
		claimed_grafana_login, from_state, to_state)
	values (p_incident_id, 'ACKNOWLEDGED', p_grafana_user_id,
		left(p_grafana_login, 320), v_state, 'ACKNOWLEDGED');
	return query select 'ACKNOWLEDGED'::text, p_incident_id, 'ACKNOWLEDGED'::text;
end
$function$;

create or replace function %s(
	p_incident_id bigint,
	p_grafana_user_id bigint,
	p_grafana_login text,
	p_confirmation text
) returns table (outcome text, result_incident_id bigint, result_state text)
language plpgsql
security definer
set search_path = pg_catalog, pg_temp
as $function$
declare
	v_state text;
begin
	select i.state into v_state
	from %s i
	where i.incident_id = p_incident_id
	for update;
	if not found then
		return query select 'NOT_FOUND'::text, p_incident_id, null::text;
		return;
	end if;
	if p_confirmation is distinct from 'RESOLVE' then
		return query select 'CONFIRMATION_REQUIRED'::text, p_incident_id, v_state;
		return;
	end if;
	if v_state = 'RESOLVED' then
		return query select 'ALREADY_RESOLVED'::text, p_incident_id, v_state;
		return;
	end if;
	update %s
	set state = 'RESOLVED', resolved_at = current_timestamp,
		resolved_by_user_id = p_grafana_user_id,
		resolved_by_login = left(p_grafana_login, 320), updated_at = current_timestamp
	where incident_id = p_incident_id;
	insert into %s (incident_id, action, claimed_grafana_user_id,
		claimed_grafana_login, from_state, to_state)
	values (p_incident_id, 'RESOLVED', p_grafana_user_id,
		left(p_grafana_login, 320), v_state, 'RESOLVED');
	return query select 'RESOLVED'::text, p_incident_id, 'RESOLVED'::text;
end
$function$;

revoke all on function %s(bigint, bigint, text, text) from public;
revoke all on function %s(bigint, bigint, text, text) from public;
`, events, events, events, events,
		incidents, incidents, supersededIdentityIndexes, incidents, incidents,
		history, incidents, history,
		incidentEvents, incidentEvents, checkpoints,
		acknowledge, incidents, incidents, history,
		resolve, incidents, incidents, history,
		acknowledge, resolve)
}

func (s *Sink) migrateConnectionStateSchema(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, s.connectionStateSchemaDDL()); err != nil {
		return fmt.Errorf("migrate PostgreSQL database connection state schema: %w", err)
	}
	return nil
}

func (s *Sink) connectionStateSchemaDDL() string {
	return fmt.Sprintf(`
create table if not exists %s (
	source_database text primary key,
	observed_at timestamptz not null,
	state text not null,
	queued_at timestamptz,
	last_failure_at timestamptz,
	last_failure text,
	last_probe_at timestamptz,
	last_probe_duration_seconds double precision,
	last_probe_error text,
	probe_attempts bigint not null,
	recovered_at timestamptz,
	scraper_instance text not null
);

create index if not exists harry_database_connection_state_state_idx
	on %s (state, observed_at desc);
`, s.connectionStateTable.Sanitize(), s.connectionStateTable.Sanitize())
}

func (s *Sink) migrateRuntimeSchema(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, s.runtimeSchemaDDL()); err != nil {
		return fmt.Errorf("migrate PostgreSQL runtime schema: %w", err)
	}
	return nil
}

func (s *Sink) runtimeSchemaDDL() string {
	return fmt.Sprintf(`
create table if not exists %s (
	observed_at timestamptz not null,
	scheduler text not null,
	trigger text not null,
	scraper_instance text not null,
	ha_scope text not null,
	scheduled_at timestamptz not null,
	started_at timestamptz not null,
	collection_finished_at timestamptz not null,
	finished_at timestamptz not null,
	configured_interval_seconds double precision not null,
	configured_query_timeout_seconds double precision,
	scheduling_lag_seconds double precision not null,
	collection_duration_seconds double precision not null,
	postgresql_write_duration_seconds double precision not null,
	total_duration_seconds double precision not null,
	missed_intervals bigint not null,
	databases_attempted bigint not null,
	databases_succeeded bigint not null,
	sample_count bigint not null,
	error_count bigint not null,
	postgresql_write_success boolean not null,
	postgresql_error_message text
) partition by range (observed_at);

create index if not exists harry_runtime_samples_scheduler_time_idx
	on %s (ha_scope, scheduler, observed_at desc);

create table if not exists %s (
	observed_at timestamptz not null,
	scheduler text not null,
	trigger text not null,
	scraper_instance text not null,
	ha_scope text not null,
	scheduled_at timestamptz not null,
	started_at timestamptz not null,
	collection_finished_at timestamptz not null,
	finished_at timestamptz not null,
	configured_interval_seconds double precision not null,
	configured_query_timeout_seconds double precision,
	scheduling_lag_seconds double precision not null,
	collection_duration_seconds double precision not null,
	postgresql_write_duration_seconds double precision not null,
	total_duration_seconds double precision not null,
	missed_intervals bigint not null,
	databases_attempted bigint not null,
	databases_succeeded bigint not null,
	sample_count bigint not null,
	error_count bigint not null,
	postgresql_write_success boolean not null,
	postgresql_error_message text,
	primary key (ha_scope, scheduler)
);
`, s.runtimeSamplesTable.Sanitize(), s.runtimeSamplesTable.Sanitize(), s.latestRuntimeStatusTable.Sanitize())
}

func (s *Sink) migrateRepositoryIngestSchema(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, s.repositoryIngestSchemaDDL()); err != nil {
		return fmt.Errorf("migrate PostgreSQL repository ingest schema: %w", err)
	}
	return nil
}

func (s *Sink) repositoryIngestSchemaDDL() string {
	return fmt.Sprintf(`
create table if not exists %s (
	sample_day timestamptz not null,
	source_database text not null,
	additional_metric_rows bigint not null default 0,
	sql_sample_rows bigint not null default 0,
	sql_text_writes bigint not null default 0,
	sql_cursor_metadata_writes bigint not null default 0,
	sql_plan_operation_writes bigint not null default 0,
	session_sample_rows bigint not null default 0,
	blocking_session_sample_rows bigint not null default 0,
	database_activity_sample_rows bigint not null default 0,
	database_status_sample_rows bigint not null default 0,
	instance_sample_rows bigint not null default 0,
	resource_limit_sample_rows bigint not null default 0,
	tablespace_sample_rows bigint not null default 0,
	asm_diskgroup_sample_rows bigint not null default 0,
	system_counter_sample_rows bigint not null default 0,
	wait_class_sample_rows bigint not null default 0,
	system_metric_sample_rows bigint not null default 0,
	dataguard_destination_rows bigint not null default 0,
	dataguard_lag_rows bigint not null default 0,
	dataguard_process_rows bigint not null default 0,
	scrape_status_rows bigint not null default 0,
	first_sample_at timestamptz,
	last_sample_at timestamptz,
	last_sql_sample_at timestamptz,
	last_session_sample_at timestamptz,
	last_database_activity_sample_at timestamptz,
	last_flushed_at timestamptz not null,
	primary key (sample_day, source_database)
) partition by range (sample_day);

alter table %s add column if not exists sql_cursor_metadata_writes bigint not null default 0;
alter table %s add column if not exists dataguard_destination_rows bigint not null default 0;
alter table %s add column if not exists dataguard_lag_rows bigint not null default 0;
alter table %s add column if not exists dataguard_process_rows bigint not null default 0;
`, s.repositoryIngestTable.Sanitize(), s.repositoryIngestTable.Sanitize(),
		s.repositoryIngestTable.Sanitize(), s.repositoryIngestTable.Sanitize(), s.repositoryIngestTable.Sanitize())
}

func (s *Sink) migrateOperationalSchema(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin PostgreSQL operational schema migration: %w", err)
	}
	defer tx.Rollback(ctx)

	backfillLatest, selectGrants, err := s.prepareLatestScrapeStatusTable(ctx, tx)
	if err != nil {
		return err
	}
	ddl := s.operationalSchemaDDL() + s.dataGuardSchemaDDL()
	if _, err := tx.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("migrate PostgreSQL operational schema: %w", err)
	}
	if err := s.restoreLatestScrapeStatusGrants(ctx, tx, selectGrants); err != nil {
		return err
	}
	if backfillLatest {
		if err := s.backfillLatestScrapeStatus(ctx, tx); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit PostgreSQL operational schema migration: %w", err)
	}
	return nil
}

func (s *Sink) dataGuardSchemaDDL() string {
	destinations := s.dataGuardDestinationTable.Sanitize()
	lag := s.dataGuardLagTable.Sanitize()
	processes := s.dataGuardProcessTable.Sanitize()
	latestStatus := s.latestScrapeStatusTable.Sanitize()
	return fmt.Sprintf(`
create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	dest_id bigint not null,
	destination_name text,
	target text,
	destination text,
	status text,
	transmit_mode text,
	affirm text,
	valid_now text,
	db_unique_name text,
	destination_type text,
	database_mode text,
	recovery_mode text,
	protection_mode text,
	synchronized text,
	synchronization_status text,
	gap_status text,
	archived_thread bigint,
	archived_sequence bigint,
	applied_thread bigint,
	applied_sequence bigint,
	applied_scn bigint,
	error_message text
) partition by range (collected_at);
create index if not exists oracle_dataguard_destination_database_time_idx
	on %s (source_database, inst_id, dest_id, collected_at desc);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	database_role text not null,
	transport_lag_seconds double precision,
	apply_lag_seconds double precision,
	apply_finish_time_seconds double precision,
	estimated_startup_seconds double precision,
	time_computed text,
	datum_time text,
	datum_age_seconds double precision
) partition by range (collected_at);
create index if not exists oracle_dataguard_lag_database_time_idx
	on %s (source_database, collected_at desc);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	database_role text not null,
	apply_processes bigint not null,
	transport_processes bigint not null,
	apply_status text,
	thread_number bigint,
	sequence_number bigint
) partition by range (collected_at);
create index if not exists oracle_dataguard_process_database_time_idx
	on %s (source_database, inst_id, collected_at desc);

create or replace view %s as
	select samples.*
	from %s samples
	join %s status
		on status.source_database = samples.source_database
		and status.collector = 'operational.dataguard'
		and status.collected_at = samples.collected_at
	where samples.collected_at >= current_timestamp - interval '1 day';

create or replace view %s as
	select samples.*
	from %s samples
	join %s status
		on status.source_database = samples.source_database
		and status.collector = 'operational.dataguard'
		and status.collected_at = samples.collected_at
	where samples.collected_at >= current_timestamp - interval '1 day';

create or replace view %s as
	select samples.*
	from %s samples
	join %s status
		on status.source_database = samples.source_database
		and status.collector = 'operational.dataguard'
		and status.collected_at = samples.collected_at
	where samples.collected_at >= current_timestamp - interval '1 day';
`,
		destinations, destinations,
		lag, lag,
		processes, processes,
		siblingIdentifier(s.dataGuardDestinationTable, "oracle_latest_dataguard_destination_samples").Sanitize(), destinations, latestStatus,
		siblingIdentifier(s.dataGuardLagTable, "oracle_latest_dataguard_lag_samples").Sanitize(), lag, latestStatus,
		siblingIdentifier(s.dataGuardProcessTable, "oracle_latest_dataguard_process_samples").Sanitize(), processes, latestStatus,
	)
}

type relationGrant struct {
	grantee     string
	grantOption bool
}

func (s *Sink) prepareLatestScrapeStatusTable(ctx context.Context, tx pgx.Tx) (bool, []relationGrant, error) {
	var relationKind string
	err := tx.QueryRow(ctx, `
select c.relkind::text
from pg_catalog.pg_class c
where c.oid = to_regclass($1)`, s.latestScrapeStatusTable.Sanitize()).Scan(&relationKind)
	if errors.Is(err, pgx.ErrNoRows) {
		return true, nil, nil
	}
	if err != nil {
		return false, nil, fmt.Errorf("inspect legacy latest scrape status relation: %w", err)
	}
	if relationKind == "r" || relationKind == "p" {
		return false, nil, nil
	}
	if relationKind != "v" {
		return false, nil, fmt.Errorf("cannot migrate %s: expected a view or table, found PostgreSQL relkind %q",
			s.latestScrapeStatusTable.Sanitize(), relationKind)
	}
	rows, err := tx.Query(ctx, `
select
	case when acl.grantee = 0 then 'PUBLIC' else pg_get_userbyid(acl.grantee) end,
	acl.is_grantable
from pg_catalog.pg_class c
cross join lateral aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) acl
where c.oid = to_regclass($1)
	and acl.privilege_type = 'SELECT'`, s.latestScrapeStatusTable.Sanitize())
	if err != nil {
		return false, nil, fmt.Errorf("read legacy latest scrape status grants: %w", err)
	}
	var grants []relationGrant
	for rows.Next() {
		var grant relationGrant
		if err := rows.Scan(&grant.grantee, &grant.grantOption); err != nil {
			rows.Close()
			return false, nil, fmt.Errorf("scan legacy latest scrape status grant: %w", err)
		}
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return false, nil, fmt.Errorf("read legacy latest scrape status grants: %w", err)
	}
	rows.Close()
	if _, err := tx.Exec(ctx, fmt.Sprintf("drop view %s", s.latestScrapeStatusTable.Sanitize())); err != nil {
		return false, nil, fmt.Errorf("drop legacy latest scrape status view: %w", err)
	}
	return true, grants, nil
}

func (s *Sink) restoreLatestScrapeStatusGrants(ctx context.Context, tx pgx.Tx, grants []relationGrant) error {
	for _, grant := range grants {
		grantee := pgx.Identifier{grant.grantee}.Sanitize()
		if grant.grantee == "PUBLIC" {
			grantee = "PUBLIC"
		}
		query := fmt.Sprintf("grant select on %s to %s", s.latestScrapeStatusTable.Sanitize(), grantee)
		if grant.grantOption {
			query += " with grant option"
		}
		if _, err := tx.Exec(ctx, query); err != nil {
			return fmt.Errorf("restore latest scrape status SELECT grant for %s: %w", grant.grantee, err)
		}
	}
	return nil
}

func (s *Sink) backfillLatestScrapeStatus(ctx context.Context, tx pgx.Tx) error {
	query := fmt.Sprintf(`
insert into %s (
	collected_at, source_database, collector, success, duration_seconds, sample_count, error_message
)
select distinct on (source_database, collector)
	collected_at, source_database, collector, success, duration_seconds, sample_count, error_message
from %s
order by source_database, collector, collected_at desc
on conflict (source_database, collector) do update set
	collected_at = excluded.collected_at,
	success = excluded.success,
	duration_seconds = excluded.duration_seconds,
	sample_count = excluded.sample_count,
	error_message = excluded.error_message
where excluded.collected_at >= %s.collected_at`,
		s.latestScrapeStatusTable.Sanitize(),
		s.scrapeStatusTable.Sanitize(),
		s.latestScrapeStatusTable.Sanitize())
	if _, err := tx.Exec(ctx, query); err != nil {
		return fmt.Errorf("backfill latest scrape status table: %w", err)
	}
	return nil
}

func (s *Sink) operationalSchemaDDL() string {
	databaseStatus := s.databaseStatusTable.Sanitize()
	instances := s.instanceTable.Sanitize()
	resourceLimits := s.resourceLimitTable.Sanitize()
	tablespaces := s.tablespaceTable.Sanitize()
	asmDiskgroups := s.asmDiskgroupTable.Sanitize()
	systemCounters := s.systemCounterTable.Sanitize()
	waitClasses := s.waitClassTable.Sanitize()
	systemMetrics := s.systemMetricTable.Sanitize()
	scrapeStatus := s.scrapeStatusTable.Sanitize()
	latestScrapeStatus := s.latestScrapeStatusTable.Sanitize()

	return fmt.Sprintf(`
create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	instance_name text not null,
	instance_status text not null,
	database_status text not null,
	startup_time timestamptz not null,
	open_mode text not null,
	database_role text not null,
	cdb text not null,
	con_id bigint not null,
	con_name text not null,
	platform_name text not null,
	dbid bigint,
	db_unique_name text,
	database_product text,
	database_edition text,
	database_version text,
	database_version_full text,
	protection_mode text,
	protection_level text
) partition by range (collected_at);
create index if not exists oracle_database_status_database_time_idx
	on %s (source_database, collected_at desc);

alter table %s add column if not exists dbid bigint;
alter table %s add column if not exists db_unique_name text;
alter table %s add column if not exists database_product text;
alter table %s add column if not exists database_edition text;
alter table %s add column if not exists database_version text;
alter table %s add column if not exists database_version_full text;
alter table %s add column if not exists protection_mode text;
alter table %s add column if not exists protection_level text;

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	user_sessions bigint not null,
	active_user_sessions bigint not null,
	background_sessions bigint not null,
	process_count bigint not null,
	cpu_count bigint,
	sga_max_bytes bigint,
	pga_aggregate_limit bigint,
	sga_allocated_bytes bigint,
	pga_allocated_bytes bigint,
	pga_max_allocated_bytes bigint
) partition by range (collected_at);
create index if not exists oracle_instance_database_time_idx
	on %s (source_database, inst_id, collected_at desc);

alter table %s add column if not exists sga_allocated_bytes bigint;
alter table %s add column if not exists pga_allocated_bytes bigint;
alter table %s add column if not exists pga_max_allocated_bytes bigint;

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	resource_name text not null,
	current_value bigint not null,
	max_value bigint not null,
	initial_limit bigint,
	limit_value bigint,
	limit_unlimited boolean not null
) partition by range (collected_at);
create index if not exists oracle_resource_limit_database_time_idx
	on %s (source_database, resource_name, inst_id, collected_at desc);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	tablespace_name text not null,
	contents text not null,
	used_bytes bigint not null,
	free_bytes bigint not null,
	max_bytes bigint not null,
	used_percent double precision not null,
	allocated_bytes bigint
) partition by range (collected_at);
create index if not exists oracle_tablespace_database_time_idx
	on %s (source_database, tablespace_name, collected_at desc);

alter table %s add column if not exists allocated_bytes bigint;

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	diskgroup_name text not null,
	total_bytes bigint not null,
	free_bytes bigint not null,
	usable_bytes bigint
) partition by range (collected_at);
create index if not exists oracle_asm_diskgroup_database_time_idx
	on %s (source_database, diskgroup_name, inst_id, collected_at desc);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	con_id bigint not null,
	stat_name text not null,
	cumulative_value bigint not null,
	delta_value bigint,
	interval_seconds double precision,
	counter_reset boolean not null
) partition by range (collected_at);
create index if not exists oracle_system_counter_database_time_idx
	on %s (source_database, stat_name, inst_id, con_id, collected_at desc);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	con_id bigint not null,
	wait_class text not null,
	cumulative_wait_micro bigint not null,
	delta_wait_micro bigint,
	interval_seconds double precision,
	counter_reset boolean not null
) partition by range (collected_at);
create index if not exists oracle_wait_class_database_time_idx
	on %s (source_database, wait_class, inst_id, con_id, collected_at desc);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	inst_id bigint not null,
	con_id bigint not null,
	metric_name text not null,
	value double precision not null,
	unit text
) partition by range (collected_at);
create index if not exists oracle_system_metric_database_time_idx
	on %s (source_database, metric_name, inst_id, con_id, collected_at desc);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	collector text not null,
	success boolean not null,
	duration_seconds double precision not null,
	sample_count bigint not null,
	error_message text
) partition by range (collected_at);
create index if not exists oracle_scrape_status_database_collector_time_idx
	on %s (source_database, collector, collected_at desc);

create table if not exists %s (
	collected_at timestamptz not null,
	source_database text not null,
	collector text not null,
	success boolean not null,
	duration_seconds double precision not null,
	sample_count bigint not null,
	error_message text,
	primary key (source_database, collector)
);

create or replace view %s as
	select samples.collected_at, samples.source_database, samples.tablespace_name,
		samples.contents, samples.used_bytes, samples.free_bytes, samples.max_bytes,
		samples.used_percent, samples.allocated_bytes
	from %s samples
	join %s status
		on status.source_database = samples.source_database
		and status.collector = 'operational.tablespaces'
		and status.collected_at = samples.collected_at
	where samples.collected_at >= current_timestamp - interval '1 day';

create or replace view %s as
	select samples.collected_at, samples.source_database, samples.inst_id,
		samples.resource_name, samples.current_value, samples.max_value,
		samples.initial_limit, samples.limit_value, samples.limit_unlimited,
		case when samples.limit_value > 0
			then samples.current_value * 100.0 / samples.limit_value
		end as used_percent
	from %s samples
	join %s status
		on status.source_database = samples.source_database
		and status.collector = 'operational.resource_limits'
		and status.collected_at = samples.collected_at
	where samples.collected_at >= current_timestamp - interval '1 day';

create or replace view %s as
	select samples.collected_at, samples.source_database, samples.inst_id,
		samples.diskgroup_name, samples.total_bytes, samples.free_bytes, samples.usable_bytes,
		case when samples.total_bytes > 0
			then (samples.total_bytes - samples.free_bytes) * 100.0 / samples.total_bytes
		end as used_percent
	from %s samples
	join %s status
		on status.source_database = samples.source_database
		and status.collector = 'operational.asm_diskgroups'
		and status.collected_at = samples.collected_at
	where samples.collected_at >= current_timestamp - interval '1 day';

create or replace view %s as
select collected_at, source_database, inst_id, con_id, stat_name, cumulative_value, delta_value,
	interval_seconds, counter_reset,
	case when interval_seconds > 0 and not counter_reset
		then delta_value / interval_seconds
	end as value_per_second
from %s;

create or replace view %s as
select collected_at, source_database, inst_id, con_id, wait_class, cumulative_wait_micro,
	delta_wait_micro, interval_seconds, counter_reset,
	case when interval_seconds > 0 and not counter_reset
		then delta_wait_micro / interval_seconds
	end as wait_micro_per_second
from %s;
`,
		databaseStatus, databaseStatus,
		databaseStatus, databaseStatus, databaseStatus, databaseStatus,
		databaseStatus, databaseStatus, databaseStatus, databaseStatus,
		instances, instances, instances, instances, instances,
		resourceLimits, resourceLimits,
		tablespaces, tablespaces, tablespaces,
		asmDiskgroups, asmDiskgroups,
		systemCounters, systemCounters,
		waitClasses, waitClasses,
		systemMetrics, systemMetrics,
		scrapeStatus, scrapeStatus,
		latestScrapeStatus,
		siblingIdentifier(s.tablespaceTable, "oracle_latest_tablespace_samples").Sanitize(), tablespaces, latestScrapeStatus,
		siblingIdentifier(s.resourceLimitTable, "oracle_latest_resource_limit_samples").Sanitize(), resourceLimits, latestScrapeStatus,
		siblingIdentifier(s.asmDiskgroupTable, "oracle_latest_asm_diskgroup_samples").Sanitize(), asmDiskgroups, latestScrapeStatus,
		siblingIdentifier(s.systemCounterTable, "oracle_system_counter_rates").Sanitize(), systemCounters,
		siblingIdentifier(s.waitClassTable, "oracle_wait_class_rates").Sanitize(), waitClasses,
	)
}

func (s *Sink) WriteSamples(ctx context.Context, batch collector.SampleBatch, summary collector.ScrapeSummary) (writeErr error) {
	writeStartedAt := time.Now()
	pendingRuntime := s.takePendingRuntime(false)
	committed := false
	runtimeRecorded := false
	defer func() {
		if !committed {
			s.requeueRuntime(pendingRuntime)
		}
		if !runtimeRecorded {
			s.recordRuntimeResult(batch.Runtime, writeStartedAt, writeErr)
		}
	}()

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin postgresql transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if err := s.ensureWritePartitions(ctx, tx, batch, pendingRuntime); err != nil {
		return err
	}

	samples := batch.AdditionalMetrics
	if len(samples) > 0 {
		rows := make([][]any, 0, len(samples))
		for _, sample := range samples {
			labels, err := json.Marshal(sample.Labels)
			if err != nil {
				return fmt.Errorf("marshal labels for %s/%s: %w", sample.Context, sample.Name, err)
			}
			rows = append(rows, []any{
				sample.CollectedAt,
				sample.Database,
				sample.Context,
				sample.Name,
				sample.Help,
				sample.Type,
				sample.Value,
				string(labels),
			})
		}

		_, err = tx.CopyFrom(
			ctx,
			s.samplesTable,
			[]string{"collected_at", "source_database", "context", "metric_name", "metric_help", "metric_type", "value", "labels"},
			pgx.CopyFromRows(rows),
		)
		if err != nil {
			return fmt.Errorf("copy metric samples: %w", err)
		}
	}

	if err := s.writeSQLTexts(ctx, tx, batch.Performance); err != nil {
		return err
	}
	if err := s.writeSQLCursorMetadata(ctx, tx, batch.Performance.SQLDetails); err != nil {
		return err
	}
	if err := s.writeSQLPlans(ctx, tx, batch.Performance); err != nil {
		return err
	}
	if err := s.writeSQLSamples(ctx, tx, batch.Performance.SQL); err != nil {
		return err
	}
	if err := s.writeSessionSamples(ctx, tx, batch.Performance.Sessions); err != nil {
		return err
	}
	if err := s.writeBlockingSessionSamples(ctx, tx, batch.Performance.BlockingSessions); err != nil {
		return err
	}
	if err := s.writeDatabaseActivitySamples(ctx, tx, batch.Performance.DatabaseActivity); err != nil {
		return err
	}
	if err := s.writeOperationalSamples(ctx, tx, batch.Operational); err != nil {
		return err
	}
	if err := s.writeScrapeStatuses(ctx, tx, batch.ScrapeStatuses); err != nil {
		return err
	}
	if err := s.writeConnectionStates(ctx, tx, batch.ConnectionStates, batch.ConnectionStatesComplete); err != nil {
		return err
	}
	if err := s.writeDiagnosticEvents(ctx, tx, batch.DiagnosticEvents); err != nil {
		return err
	}
	if err := s.writeDiagnosticCheckpoints(ctx, tx, batch.DiagnosticCheckpoints); err != nil {
		return err
	}
	if err := s.writeRuntimeSamples(ctx, tx, pendingRuntime); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit postgresql transaction: %w", err)
	}
	committed = true
	s.recordRepositoryIngest(batch)
	if err := s.flushRepositoryIngest(ctx, false); err != nil {
		s.logger.Warn("Unable to flush PostgreSQL repository ingestion accounting", "error", err)
	}
	logWrite := s.logger.Info
	if batch.Count() == 0 && summary.TotalErrors == 0 {
		logWrite = s.logger.Debug
	}
	logWrite("Scrape batch persisted", sampleWriteLogArgs(batch, summary)...)
	s.cleanupRetention(ctx)
	s.recordRuntimeResult(batch.Runtime, writeStartedAt, nil)
	runtimeRecorded = true
	return nil
}

func sampleWriteLogArgs(batch collector.SampleBatch, summary collector.ScrapeSummary) []any {
	args := make([]any, 0, 32)
	if batch.Runtime != nil && batch.Runtime.Scheduler != "" {
		args = append(args, "scheduler", batch.Runtime.Scheduler)
	} else if len(batch.ScrapeStatuses) == 1 {
		status := batch.ScrapeStatuses[0]
		if status.Collector != "" {
			args = append(args, "collector", status.Collector)
		}
		if status.Database != "" {
			args = append(args, "database", status.Database)
		}
	}
	addCount := func(name string, count int) {
		if count > 0 {
			args = append(args, name, count)
		}
	}
	addCount("samples", len(batch.AdditionalMetrics))
	addCount("sql_samples", len(batch.Performance.SQL))
	addCount("sql_texts", len(batch.Performance.SQLTexts))
	addCount("sql_cursor_metadata", len(batch.Performance.SQLDetails))
	addCount("sql_plan_operations", len(batch.Performance.SQLPlans))
	addCount("session_samples", len(batch.Performance.Sessions))
	addCount("blocking_session_samples", len(batch.Performance.BlockingSessions))
	addCount("database_activity_samples", len(batch.Performance.DatabaseActivity))
	addCount("operational_samples", batch.Operational.Count())
	addCount("scrape_statuses", len(batch.ScrapeStatuses))
	addCount("connection_states", len(batch.ConnectionStates))
	addCount("diagnostic_events", len(batch.DiagnosticEvents))
	addCount("errors", summary.TotalErrors)
	return append(args, "collection_duration", summary.DurationSeconds)
}

// DiagnosticCheckpoint returns the durable scan boundary for a database.
func (s *Sink) DiagnosticCheckpoint(ctx context.Context, database string) (time.Time, bool, error) {
	query := fmt.Sprintf("select scanned_through from %s where source_database = $1",
		s.diagnosticCheckpointTable.Sanitize())
	var checkpoint time.Time
	err := s.pool.QueryRow(ctx, query, database).Scan(&checkpoint)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read HARM diagnostic checkpoint for %s: %w", database, err)
	}
	return checkpoint, true, nil
}

func (s *Sink) writeDiagnosticCheckpoints(
	ctx context.Context,
	tx pgx.Tx,
	checkpoints []collector.DiagnosticCheckpoint,
) error {
	query := fmt.Sprintf(`insert into %s (source_database, scanned_through, updated_at)
values ($1, $2, $3)
on conflict (source_database) do update set
	scanned_through = greatest(%s.scanned_through, excluded.scanned_through),
	updated_at = excluded.updated_at`,
		s.diagnosticCheckpointTable.Sanitize(), s.diagnosticCheckpointTable.Sanitize())
	for _, checkpoint := range checkpoints {
		if _, err := tx.Exec(ctx, query, checkpoint.Database, checkpoint.ScannedThrough, checkpoint.UpdatedAt); err != nil {
			return fmt.Errorf("upsert HARM diagnostic checkpoint for %s: %w", checkpoint.Database, err)
		}
	}
	return nil
}

// writeDiagnosticEvents stores evidence and opens or advances the incidents it
// reports.
//
// The collection window deliberately overlaps the previous one, so most events
// in a pass have already been stored. Discovering that one statement at a time
// cost a round trip per duplicate, which during an alert-log storm meant
// thousands of serialized round trips inside a single transaction. Inserts are
// therefore batched, and the incident logic runs only for rows that actually
// inserted.
func (s *Sink) writeDiagnosticEvents(
	ctx context.Context,
	tx pgx.Tx,
	events []collector.DiagnosticAlertEvent,
) error {
	if len(events) == 0 {
		return nil
	}

	inserted, err := s.insertDiagnosticEvents(ctx, tx, events)
	if err != nil {
		return err
	}
	if len(inserted) == 0 {
		return nil
	}

	links := make([]diagnosticIncidentLink, 0, len(inserted))
	for _, event := range inserted {
		for index, fault := range diagnosticEventFaults(event) {
			incidentID, err := s.recordDiagnosticOccurrence(ctx, tx, event, fault)
			if err != nil {
				return err
			}
			links = append(links, diagnosticIncidentLink{
				event:      event,
				fault:      fault,
				incidentID: incidentID,
				primary:    index == 0,
			})
		}
	}
	return s.writeDiagnosticIncidentLinks(ctx, tx, links)
}

// diagnosticEventFaults returns the faults an event reports, falling back to
// its primary code. An event built outside the collector still has to open the
// incident it names rather than vanish.
func diagnosticEventFaults(event collector.DiagnosticAlertEvent) []collector.DiagnosticFault {
	if len(event.Faults) > 0 {
		return event.Faults
	}
	fault := collector.DiagnosticFault{ORACode: event.ORACode}
	if event.FaultSignature != nil {
		fault.FaultSignature = *event.FaultSignature
	}
	return []collector.DiagnosticFault{fault}
}

// insertDiagnosticEvents stores every event in one batch and returns only the
// ones this pass actually inserted. An event already present is evidence that
// has been accounted for, so repeating its incident bookkeeping would inflate
// occurrence counts.
func (s *Sink) insertDiagnosticEvents(
	ctx context.Context,
	tx pgx.Tx,
	events []collector.DiagnosticAlertEvent,
) ([]collector.DiagnosticAlertEvent, error) {
	insertEvent := fmt.Sprintf(`insert into %s (
	event_time, event_id, collected_at, source_database, inst_id, con_id,
	container_name, record_id, ora_code, message_type, message_level, message_id,
	problem_key, fault_signature, message_text
) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
on conflict (event_time, event_id) do nothing`, s.diagnosticEventsTable.Sanitize())

	batch := &pgx.Batch{}
	for _, event := range events {
		batch.Queue(insertEvent,
			event.EventTime, event.EventID, event.CollectedAt, event.Database, event.InstID,
			event.ConID, event.ContainerName, event.RecordID, event.ORACode, event.MessageType,
			event.MessageLevel, event.MessageID, event.ProblemKey, event.FaultSignature,
			event.MessageText)
	}
	results := tx.SendBatch(ctx, batch)
	inserted := make([]collector.DiagnosticAlertEvent, 0, len(events))
	for _, event := range events {
		tag, err := results.Exec()
		if err != nil {
			_ = results.Close()
			return nil, fmt.Errorf("insert Oracle diagnostic event %s: %w", event.EventID, err)
		}
		if tag.RowsAffected() > 0 {
			inserted = append(inserted, event)
		}
	}
	// The batch must be closed before the transaction runs anything else.
	if err := results.Close(); err != nil {
		return nil, fmt.Errorf("close Oracle diagnostic event batch: %w", err)
	}
	return inserted, nil
}

// diagnosticIncidentLink records that one event is evidence for one incident.
type diagnosticIncidentLink struct {
	event      collector.DiagnosticAlertEvent
	fault      collector.DiagnosticFault
	incidentID int64
	// primary marks the first fault of a message, which the event row names in
	// its own incident_id column for queries written before the link existed.
	primary bool
}

func (s *Sink) writeDiagnosticIncidentLinks(
	ctx context.Context,
	tx pgx.Tx,
	links []diagnosticIncidentLink,
) error {
	if len(links) == 0 {
		return nil
	}
	linkIncident := fmt.Sprintf(`insert into %s (
	event_time, event_id, incident_id, ora_code, fault_signature
) values ($1, $2, $3, $4, $5)
on conflict (event_time, event_id, incident_id) do nothing`,
		s.harmIncidentEventsTable.Sanitize())
	// The event row keeps naming its primary incident, so existing queries over
	// this table are unaffected by the many-to-many link.
	linkEvent := fmt.Sprintf(`update %s set incident_id = $1
where event_time = $2 and event_id = $3`, s.diagnosticEventsTable.Sanitize())

	batch := &pgx.Batch{}
	queued := 0
	for _, link := range links {
		batch.Queue(linkIncident, link.event.EventTime, link.event.EventID,
			link.incidentID, link.fault.ORACode, nullableFaultSignature(link.fault.FaultSignature))
		queued++
		if link.primary {
			batch.Queue(linkEvent, link.incidentID, link.event.EventTime, link.event.EventID)
			queued++
		}
	}
	results := tx.SendBatch(ctx, batch)
	for i := 0; i < queued; i++ {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return fmt.Errorf("link Oracle diagnostic evidence to incidents: %w", err)
		}
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("close Oracle diagnostic evidence link batch: %w", err)
	}
	return nil
}

// nullableFaultSignature keeps the column null rather than empty when a fault
// carries no arguments, so that identity comparisons stay consistent with the
// coalesce used in the unique index.
func nullableFaultSignature(signature string) *string {
	if signature == "" {
		return nil
	}
	return &signature
}

// errDiagnosticIncidentRaced reports that the active incident an occurrence
// was about to join was resolved by an operator between statements. It is a
// normal concurrent outcome rather than a failure: retrying either attaches
// the event to that now-resolved incident as delayed evidence, or opens a new
// incident, depending on whether the event predates the resolution.
var errDiagnosticIncidentRaced = errors.New("active HARM incident was resolved concurrently")

// diagnosticOccurrenceAttempts bounds the retry above. Two attempts suffice in
// practice because the second one sees the committed RESOLVED state.
const diagnosticOccurrenceAttempts = 3

func (s *Sink) recordDiagnosticOccurrence(
	ctx context.Context,
	tx pgx.Tx,
	event collector.DiagnosticAlertEvent,
	fault collector.DiagnosticFault,
) (int64, error) {
	for attempt := 0; attempt < diagnosticOccurrenceAttempts; attempt++ {
		incidentID, err := s.attachDiagnosticOccurrence(ctx, tx, event, fault)
		if err == nil {
			return incidentID, nil
		}
		if !errors.Is(err, errDiagnosticIncidentRaced) {
			return 0, err
		}
	}
	return 0, fmt.Errorf("record HARM occurrence for %s/%s: %w",
		event.Database, fault.ORACode, errDiagnosticIncidentRaced)
}

// attachDiagnosticOccurrence joins one event to its incident. Active incident
// identity is (source database, instance, container, ORA code, problem key):
// problem_key is what separates unrelated ORA-00600 and ORA-07445 failures on
// the same instance, so it must not collapse them into a single incident.
func (s *Sink) attachDiagnosticOccurrence(
	ctx context.Context,
	tx pgx.Tx,
	event collector.DiagnosticAlertEvent,
	fault collector.DiagnosticFault,
) (int64, error) {
	incidents := s.harmIncidentsTable.Sanitize()
	faultSignature := nullableFaultSignature(fault.FaultSignature)
	var incidentID int64

	// An event timestamped at or before a prior resolution is delayed evidence,
	// not a reason to reopen that incident.
	lateQuery := fmt.Sprintf(`select incident_id from %s
where source_database = $1 and inst_id = $2 and con_id is not distinct from $3
	and ora_code = $4 and coalesce(problem_key, '') = coalesce($5, '')
	and coalesce(fault_signature, '') = coalesce($6, '')
	and state = 'RESOLVED' and resolved_at >= $7
order by resolved_at desc limit 1 for update`, incidents)
	err := tx.QueryRow(ctx, lateQuery, event.Database, event.InstID, event.ConID,
		fault.ORACode, event.ProblemKey, faultSignature, event.EventTime).Scan(&incidentID)
	if err == nil {
		update := fmt.Sprintf(`update %s set
		first_seen_at = least(first_seen_at, $2),
		last_seen_at = greatest(last_seen_at, $2),
		occurrence_count = occurrence_count + 1,
		latest_message = case when $2 >= last_seen_at then $3 else latest_message end,
		updated_at = current_timestamp
	where incident_id = $1`, incidents)
		if _, err := tx.Exec(ctx, update, incidentID, event.EventTime, event.MessageText); err != nil {
			return 0, fmt.Errorf("attach delayed diagnostic occurrence to incident %d: %w", incidentID, err)
		}
		return incidentID, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("find resolved HARM incident for delayed event: %w", err)
	}

	insert := fmt.Sprintf(`insert into %s (
		source_database, inst_id, con_id, container_name, ora_code, problem_key,
		fault_signature, first_seen_at, last_seen_at, occurrence_count, latest_message
	) values ($1, $2, $3, $4, $5, $6, $7, $8, $8, 1, $9)
	on conflict (source_database, inst_id, (coalesce(con_id, -1)), ora_code,
			(coalesce(problem_key, '')), (coalesce(fault_signature, '')))
		where state in ('OPEN', 'ACKNOWLEDGED') do nothing
	returning incident_id`, incidents)
	err = tx.QueryRow(ctx, insert, event.Database, event.InstID, event.ConID,
		event.ContainerName, fault.ORACode, event.ProblemKey, faultSignature,
		event.EventTime, event.MessageText).Scan(&incidentID)
	if err == nil {
		history := fmt.Sprintf(`insert into %s
			(incident_id, action, from_state, to_state)
		values ($1, 'OPENED', null, 'OPEN')`, s.harmHistoryTable.Sanitize())
		if _, err := tx.Exec(ctx, history, incidentID); err != nil {
			return 0, fmt.Errorf("record opening of HARM incident %d: %w", incidentID, err)
		}
		return incidentID, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("create HARM incident for %s/%s: %w", event.Database, fault.ORACode, err)
	}

	// problem_key and fault_signature are identity now, so they are matched
	// instead of overwritten.
	update := fmt.Sprintf(`update %s set
		first_seen_at = least(first_seen_at, $5),
		last_seen_at = greatest(last_seen_at, $5),
		occurrence_count = occurrence_count + 1,
		latest_message = case when $5 >= last_seen_at then $6 else latest_message end,
		container_name = coalesce($4, container_name),
		updated_at = current_timestamp
	where source_database = $1 and inst_id = $2 and con_id is not distinct from $3
		and ora_code = $8 and coalesce(problem_key, '') = coalesce($7, '')
		and coalesce(fault_signature, '') = coalesce($9, '')
		and state in ('OPEN', 'ACKNOWLEDGED')
	returning incident_id`, incidents)
	err = tx.QueryRow(ctx, update, event.Database, event.InstID, event.ConID,
		event.ContainerName, event.EventTime, event.MessageText, event.ProblemKey,
		fault.ORACode, faultSignature).Scan(&incidentID)
	if errors.Is(err, pgx.ErrNoRows) {
		// The insert was blocked by an active incident that an operator resolved
		// before this statement ran. Nothing is wrong; retry resolves it.
		return 0, errDiagnosticIncidentRaced
	}
	if err != nil {
		return 0, fmt.Errorf("update active HARM incident for %s/%s: %w", event.Database, fault.ORACode, err)
	}
	return incidentID, nil
}

func (s *Sink) writeConnectionStates(ctx context.Context, tx pgx.Tx, samples []collector.DatabaseConnectionStateSample, complete bool) error {
	if len(samples) == 0 {
		if complete {
			query := fmt.Sprintf("delete from %s", s.connectionStateTable.Sanitize())
			if _, err := tx.Exec(ctx, query); err != nil {
				return fmt.Errorf("remove unconfigured database connection state: %w", err)
			}
		}
		return nil
	}
	query := fmt.Sprintf(`insert into %s as existing (
		source_database, observed_at, state, queued_at, last_failure_at, last_failure,
		last_probe_at, last_probe_duration_seconds, last_probe_error, probe_attempts,
		recovered_at, scraper_instance
	) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	on conflict (source_database) do update set
		observed_at = excluded.observed_at,
		state = excluded.state,
		queued_at = excluded.queued_at,
		last_failure_at = excluded.last_failure_at,
		last_failure = excluded.last_failure,
		last_probe_at = excluded.last_probe_at,
		last_probe_duration_seconds = excluded.last_probe_duration_seconds,
		last_probe_error = excluded.last_probe_error,
		probe_attempts = excluded.probe_attempts,
		recovered_at = excluded.recovered_at,
		scraper_instance = excluded.scraper_instance
	where excluded.observed_at >= existing.observed_at`, s.connectionStateTable.Sanitize())

	batch := &pgx.Batch{}
	for _, sample := range samples {
		batch.Queue(query,
			sample.Database, sample.ObservedAt, sample.State, sample.QueuedAt,
			sample.LastFailureAt, sample.LastFailure, sample.LastProbeAt,
			sample.LastProbeDurationSeconds, sample.LastProbeError, sample.ProbeAttempts,
			sample.RecoveredAt, sample.ScraperInstance,
		)
	}
	results := tx.SendBatch(ctx, batch)
	for range samples {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return fmt.Errorf("upsert database connection state: %w", err)
		}
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("close database connection state batch: %w", err)
	}
	if complete {
		databases := make([]string, 0, len(samples))
		for _, sample := range samples {
			databases = append(databases, sample.Database)
		}
		query := fmt.Sprintf("delete from %s where not (source_database = any($1))", s.connectionStateTable.Sanitize())
		if _, err := tx.Exec(ctx, query, databases); err != nil {
			return fmt.Errorf("remove unconfigured database connection state: %w", err)
		}
	}
	return nil
}

func (s *Sink) recordRuntimeResult(sample *collector.RuntimeSample, writeStartedAt time.Time, writeErr error) {
	if sample == nil {
		return
	}
	completed := *sample
	completed.FinishedAt = time.Now()
	completed.ObservedAt = completed.FinishedAt
	completed.PostgreSQLWriteDurationSeconds = completed.FinishedAt.Sub(writeStartedAt).Seconds()
	completed.TotalDurationSeconds = completed.FinishedAt.Sub(completed.ScheduledAt).Seconds()
	if completed.TotalDurationSeconds < 0 {
		completed.TotalDurationSeconds = 0
	}
	completed.PostgreSQLWriteSuccess = writeErr == nil
	if writeErr != nil {
		message := writeErr.Error()
		if len(message) > 2000 {
			message = message[:2000]
		}
		completed.PostgreSQLErrorMessage = &message
	}
	s.queueRuntime(completed)
}

func (s *Sink) queueRuntime(samples ...collector.RuntimeSample) {
	if len(samples) == 0 {
		return
	}
	s.runtimeMu.Lock()
	s.pendingRuntime = append(s.pendingRuntime, samples...)
	dropped := len(s.pendingRuntime) - maxPendingRuntimeSamples
	if dropped > 0 {
		copy(s.pendingRuntime, s.pendingRuntime[dropped:])
		s.pendingRuntime = s.pendingRuntime[:maxPendingRuntimeSamples]
	}
	s.runtimeMu.Unlock()
	if dropped > 0 {
		s.logger.Warn("Dropped oldest buffered runtime telemetry after PostgreSQL write failures", "samples", dropped)
	}
}

func (s *Sink) takePendingRuntime(force bool) []collector.RuntimeSample {
	s.runtimeMu.Lock()
	defer s.runtimeMu.Unlock()
	if len(s.pendingRuntime) == 0 {
		return nil
	}
	now := time.Now()
	interval := s.runtimeFlushInterval
	if interval <= 0 {
		interval = runtimeTelemetryFlushInterval
	}
	if !force && !s.lastRuntimeFlushAttempt.IsZero() && now.Sub(s.lastRuntimeFlushAttempt) < interval {
		return nil
	}
	s.lastRuntimeFlushAttempt = now
	samples := s.pendingRuntime
	s.pendingRuntime = nil
	return samples
}

func (s *Sink) requeueRuntime(samples []collector.RuntimeSample) {
	if len(samples) == 0 {
		return
	}
	s.runtimeMu.Lock()
	s.pendingRuntime = append(samples, s.pendingRuntime...)
	dropped := len(s.pendingRuntime) - maxPendingRuntimeSamples
	if dropped > 0 {
		s.pendingRuntime = s.pendingRuntime[dropped:]
	}
	s.runtimeMu.Unlock()
	if dropped > 0 {
		s.logger.Warn("Dropped oldest buffered runtime telemetry after PostgreSQL write failures", "samples", dropped)
	}
}

func (s *Sink) writeRuntimeSamples(ctx context.Context, tx pgx.Tx, samples []collector.RuntimeSample) error {
	if len(samples) == 0 {
		return nil
	}
	columns := []string{
		"observed_at", "scheduler", "trigger", "scraper_instance", "ha_scope",
		"scheduled_at", "started_at", "collection_finished_at", "finished_at",
		"configured_interval_seconds", "configured_query_timeout_seconds",
		"scheduling_lag_seconds", "collection_duration_seconds", "postgresql_write_duration_seconds",
		"total_duration_seconds", "missed_intervals", "databases_attempted", "databases_succeeded",
		"sample_count", "error_count", "postgresql_write_success", "postgresql_error_message",
	}
	rows := make([][]any, 0, len(samples))
	for _, sample := range samples {
		rows = append(rows, []any{
			sample.ObservedAt, sample.Scheduler, sample.Trigger, sample.ScraperInstance, sample.HAScope,
			sample.ScheduledAt, sample.StartedAt, sample.CollectionFinishedAt, sample.FinishedAt,
			sample.ConfiguredIntervalSeconds, sample.ConfiguredQueryTimeoutSeconds,
			sample.SchedulingLagSeconds, sample.CollectionDurationSeconds, sample.PostgreSQLWriteDurationSeconds,
			sample.TotalDurationSeconds, sample.MissedIntervals, sample.DatabasesAttempted, sample.DatabasesSucceeded,
			sample.SampleCount, sample.ErrorCount, sample.PostgreSQLWriteSuccess, sample.PostgreSQLErrorMessage,
		})
	}
	if err := copyRows(ctx, tx, s.runtimeSamplesTable, columns, rows, "runtime samples"); err != nil {
		return err
	}

	query := fmt.Sprintf(`
insert into %s (%s)
values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
on conflict (ha_scope, scheduler) do update set
	observed_at = excluded.observed_at,
	trigger = excluded.trigger,
	scraper_instance = excluded.scraper_instance,
	scheduled_at = excluded.scheduled_at,
	started_at = excluded.started_at,
	collection_finished_at = excluded.collection_finished_at,
	finished_at = excluded.finished_at,
	configured_interval_seconds = excluded.configured_interval_seconds,
	configured_query_timeout_seconds = excluded.configured_query_timeout_seconds,
	scheduling_lag_seconds = excluded.scheduling_lag_seconds,
	collection_duration_seconds = excluded.collection_duration_seconds,
	postgresql_write_duration_seconds = excluded.postgresql_write_duration_seconds,
	total_duration_seconds = excluded.total_duration_seconds,
	missed_intervals = excluded.missed_intervals,
	databases_attempted = excluded.databases_attempted,
	databases_succeeded = excluded.databases_succeeded,
	sample_count = excluded.sample_count,
	error_count = excluded.error_count,
	postgresql_write_success = excluded.postgresql_write_success,
	postgresql_error_message = excluded.postgresql_error_message
where excluded.observed_at >= %s.observed_at`,
		s.latestRuntimeStatusTable.Sanitize(), strings.Join(columns, ", "), s.latestRuntimeStatusTable.Sanitize())
	type latestKey struct {
		scope     string
		scheduler string
	}
	latest := make(map[latestKey]int)
	for index, sample := range samples {
		key := latestKey{scope: sample.HAScope, scheduler: sample.Scheduler}
		if current, ok := latest[key]; !ok || sample.ObservedAt.After(samples[current].ObservedAt) {
			latest[key] = index
		}
	}
	batch := &pgx.Batch{}
	for _, index := range latest {
		batch.Queue(query, rows[index]...)
	}
	results := tx.SendBatch(ctx, batch)
	for range latest {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return fmt.Errorf("upsert latest runtime status: %w", err)
		}
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("close latest runtime status batch: %w", err)
	}
	return nil
}

type repositoryIngestKey struct {
	day      time.Time
	database string
}

type repositoryIngestCounts struct {
	additionalMetricRows         int64
	sqlSampleRows                int64
	sqlTextWrites                int64
	sqlCursorMetadataWrites      int64
	sqlPlanOperationWrites       int64
	sessionSampleRows            int64
	blockingSessionSampleRows    int64
	databaseActivitySampleRows   int64
	databaseStatusSampleRows     int64
	instanceSampleRows           int64
	resourceLimitSampleRows      int64
	tablespaceSampleRows         int64
	asmDiskgroupSampleRows       int64
	systemCounterSampleRows      int64
	waitClassSampleRows          int64
	systemMetricSampleRows       int64
	dataGuardDestinationRows     int64
	dataGuardLagRows             int64
	dataGuardProcessRows         int64
	scrapeStatusRows             int64
	firstSampleAt                time.Time
	lastSampleAt                 time.Time
	lastSQLSampleAt              time.Time
	lastSessionSampleAt          time.Time
	lastDatabaseActivitySampleAt time.Time
}

func (c *repositoryIngestCounts) observe(sampleTime time.Time) {
	if sampleTime.IsZero() {
		return
	}
	if c.firstSampleAt.IsZero() || sampleTime.Before(c.firstSampleAt) {
		c.firstSampleAt = sampleTime
	}
	if c.lastSampleAt.IsZero() || sampleTime.After(c.lastSampleAt) {
		c.lastSampleAt = sampleTime
	}
}

func (c *repositoryIngestCounts) add(other repositoryIngestCounts) {
	c.additionalMetricRows += other.additionalMetricRows
	c.sqlSampleRows += other.sqlSampleRows
	c.sqlTextWrites += other.sqlTextWrites
	c.sqlCursorMetadataWrites += other.sqlCursorMetadataWrites
	c.sqlPlanOperationWrites += other.sqlPlanOperationWrites
	c.sessionSampleRows += other.sessionSampleRows
	c.blockingSessionSampleRows += other.blockingSessionSampleRows
	c.databaseActivitySampleRows += other.databaseActivitySampleRows
	c.databaseStatusSampleRows += other.databaseStatusSampleRows
	c.instanceSampleRows += other.instanceSampleRows
	c.resourceLimitSampleRows += other.resourceLimitSampleRows
	c.tablespaceSampleRows += other.tablespaceSampleRows
	c.asmDiskgroupSampleRows += other.asmDiskgroupSampleRows
	c.systemCounterSampleRows += other.systemCounterSampleRows
	c.waitClassSampleRows += other.waitClassSampleRows
	c.systemMetricSampleRows += other.systemMetricSampleRows
	c.dataGuardDestinationRows += other.dataGuardDestinationRows
	c.dataGuardLagRows += other.dataGuardLagRows
	c.dataGuardProcessRows += other.dataGuardProcessRows
	c.scrapeStatusRows += other.scrapeStatusRows
	if c.firstSampleAt.IsZero() || (!other.firstSampleAt.IsZero() && other.firstSampleAt.Before(c.firstSampleAt)) {
		c.firstSampleAt = other.firstSampleAt
	}
	if other.lastSampleAt.After(c.lastSampleAt) {
		c.lastSampleAt = other.lastSampleAt
	}
	if other.lastSQLSampleAt.After(c.lastSQLSampleAt) {
		c.lastSQLSampleAt = other.lastSQLSampleAt
	}
	if other.lastSessionSampleAt.After(c.lastSessionSampleAt) {
		c.lastSessionSampleAt = other.lastSessionSampleAt
	}
	if other.lastDatabaseActivitySampleAt.After(c.lastDatabaseActivitySampleAt) {
		c.lastDatabaseActivitySampleAt = other.lastDatabaseActivitySampleAt
	}
}

func addRepositoryIngestValues[T any](
	counts map[repositoryIngestKey]repositoryIngestCounts,
	values []T,
	identity func(T) (time.Time, string),
	increment func(*repositoryIngestCounts, time.Time),
) {
	for _, value := range values {
		sampleTime, database := identity(value)
		if sampleTime.IsZero() || database == "" {
			continue
		}
		key := repositoryIngestKey{day: dayStartUTC(sampleTime), database: database}
		entry := counts[key]
		entry.observe(sampleTime)
		increment(&entry, sampleTime)
		counts[key] = entry
	}
}

func collectRepositoryIngest(batch collector.SampleBatch) map[repositoryIngestKey]repositoryIngestCounts {
	counts := make(map[repositoryIngestKey]repositoryIngestCounts)
	addRepositoryIngestValues(counts, batch.AdditionalMetrics,
		func(v collector.MetricSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.additionalMetricRows++ })
	addRepositoryIngestValues(counts, batch.Performance.SQL,
		func(v collector.SQLSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, at time.Time) {
			c.sqlSampleRows++
			if at.After(c.lastSQLSampleAt) {
				c.lastSQLSampleAt = at
			}
		})
	addRepositoryIngestValues(counts, batch.Performance.SQLTexts,
		func(v collector.SQLTextSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.sqlTextWrites++ })
	addRepositoryIngestValues(counts, batch.Performance.SQLDetails,
		func(v collector.SQLSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.sqlCursorMetadataWrites++ })
	addRepositoryIngestValues(counts, batch.Performance.SQLPlans,
		func(v collector.SQLPlanOperation) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.sqlPlanOperationWrites++ })
	addRepositoryIngestValues(counts, batch.Performance.Sessions,
		func(v collector.SessionSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, at time.Time) {
			c.sessionSampleRows++
			if at.After(c.lastSessionSampleAt) {
				c.lastSessionSampleAt = at
			}
		})
	addRepositoryIngestValues(counts, batch.Performance.BlockingSessions,
		func(v collector.BlockingSessionSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.blockingSessionSampleRows++ })
	addRepositoryIngestValues(counts, batch.Performance.DatabaseActivity,
		func(v collector.DatabaseActivitySample) (time.Time, string) { return v.SampleTime, v.Database },
		func(c *repositoryIngestCounts, at time.Time) {
			c.databaseActivitySampleRows++
			if at.After(c.lastDatabaseActivitySampleAt) {
				c.lastDatabaseActivitySampleAt = at
			}
		})
	addRepositoryIngestValues(counts, batch.Operational.DatabaseStatus,
		func(v collector.DatabaseStatusSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.databaseStatusSampleRows++ })
	addRepositoryIngestValues(counts, batch.Operational.Instances,
		func(v collector.InstanceSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.instanceSampleRows++ })
	addRepositoryIngestValues(counts, batch.Operational.ResourceLimits,
		func(v collector.ResourceLimitSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.resourceLimitSampleRows++ })
	addRepositoryIngestValues(counts, batch.Operational.Tablespaces,
		func(v collector.TablespaceSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.tablespaceSampleRows++ })
	addRepositoryIngestValues(counts, batch.Operational.ASMDiskgroups,
		func(v collector.ASMDiskgroupSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.asmDiskgroupSampleRows++ })
	addRepositoryIngestValues(counts, batch.Operational.SystemCounters,
		func(v collector.SystemCounterSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.systemCounterSampleRows++ })
	addRepositoryIngestValues(counts, batch.Operational.WaitClasses,
		func(v collector.WaitClassSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.waitClassSampleRows++ })
	addRepositoryIngestValues(counts, batch.Operational.SystemMetrics,
		func(v collector.SystemMetricSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.systemMetricSampleRows++ })
	addRepositoryIngestValues(counts, batch.Operational.DataGuardDestinations,
		func(v collector.DataGuardDestinationSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.dataGuardDestinationRows++ })
	addRepositoryIngestValues(counts, batch.Operational.DataGuardLag,
		func(v collector.DataGuardLagSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.dataGuardLagRows++ })
	addRepositoryIngestValues(counts, batch.Operational.DataGuardProcesses,
		func(v collector.DataGuardProcessSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.dataGuardProcessRows++ })
	addRepositoryIngestValues(counts, batch.ScrapeStatuses,
		func(v collector.ScrapeStatusSample) (time.Time, string) { return v.CollectedAt, v.Database },
		func(c *repositoryIngestCounts, _ time.Time) { c.scrapeStatusRows++ })
	return counts
}

func (s *Sink) recordRepositoryIngest(batch collector.SampleBatch) {
	counts := collectRepositoryIngest(batch)
	if len(counts) == 0 {
		return
	}
	s.ingestMu.Lock()
	defer s.ingestMu.Unlock()
	for key, value := range counts {
		pending := s.pendingIngest[key]
		pending.add(value)
		s.pendingIngest[key] = pending
	}
}

func (s *Sink) flushRepositoryIngest(ctx context.Context, force bool) error {
	s.ingestFlushMu.Lock()
	defer s.ingestFlushMu.Unlock()

	now := time.Now().UTC()
	s.ingestMu.Lock()
	interval := s.ingestFlushInterval
	if interval <= 0 {
		interval = repositoryIngestFlushInterval
	}
	if !force && !s.lastIngestFlushAttempt.IsZero() && now.Sub(s.lastIngestFlushAttempt) < interval {
		s.ingestMu.Unlock()
		return nil
	}
	s.lastIngestFlushAttempt = now
	pending := s.pendingIngest
	s.pendingIngest = make(map[repositoryIngestKey]repositoryIngestCounts)
	s.ingestMu.Unlock()
	if len(pending) == 0 {
		return nil
	}

	if err := s.writeRepositoryIngest(ctx, pending, now); err != nil {
		s.ingestMu.Lock()
		for key, value := range pending {
			current := s.pendingIngest[key]
			current.add(value)
			s.pendingIngest[key] = current
		}
		s.ingestMu.Unlock()
		return err
	}
	return nil
}

func (s *Sink) writeRepositoryIngest(
	ctx context.Context,
	counts map[repositoryIngestKey]repositoryIngestCounts,
	flushedAt time.Time,
) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin repository ingestion transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	days := make([]time.Time, 0, len(counts))
	keys := make([]repositoryIngestKey, 0, len(counts))
	for key := range counts {
		days = append(days, key.day)
		keys = append(keys, key)
	}
	if err := ensureRepositoryIngestPartitions(ctx, tx, s.repositoryIngestTable, days); err != nil {
		return fmt.Errorf("ensure repository ingestion partitions: %w", err)
	}
	slices.SortFunc(keys, func(a, b repositoryIngestKey) int {
		if cmp := a.day.Compare(b.day); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.database, b.database)
	})

	table := s.repositoryIngestTable.Sanitize()
	query := fmt.Sprintf(`
insert into %s (
	sample_day, source_database, additional_metric_rows, sql_sample_rows,
	sql_text_writes, sql_cursor_metadata_writes, sql_plan_operation_writes, session_sample_rows,
	blocking_session_sample_rows, database_activity_sample_rows,
	database_status_sample_rows, instance_sample_rows, resource_limit_sample_rows,
	tablespace_sample_rows, asm_diskgroup_sample_rows, system_counter_sample_rows,
	wait_class_sample_rows, system_metric_sample_rows, dataguard_destination_rows,
	dataguard_lag_rows, dataguard_process_rows, scrape_status_rows,
	first_sample_at, last_sample_at, last_sql_sample_at, last_session_sample_at,
	last_database_activity_sample_at, last_flushed_at
)
values (
	$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
	$13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24,
	$25, $26, $27, $28
)
on conflict (sample_day, source_database) do update set
	additional_metric_rows = %s.additional_metric_rows + excluded.additional_metric_rows,
	sql_sample_rows = %s.sql_sample_rows + excluded.sql_sample_rows,
	sql_text_writes = %s.sql_text_writes + excluded.sql_text_writes,
	sql_cursor_metadata_writes = %s.sql_cursor_metadata_writes + excluded.sql_cursor_metadata_writes,
	sql_plan_operation_writes = %s.sql_plan_operation_writes + excluded.sql_plan_operation_writes,
	session_sample_rows = %s.session_sample_rows + excluded.session_sample_rows,
	blocking_session_sample_rows = %s.blocking_session_sample_rows + excluded.blocking_session_sample_rows,
	database_activity_sample_rows = %s.database_activity_sample_rows + excluded.database_activity_sample_rows,
	database_status_sample_rows = %s.database_status_sample_rows + excluded.database_status_sample_rows,
	instance_sample_rows = %s.instance_sample_rows + excluded.instance_sample_rows,
	resource_limit_sample_rows = %s.resource_limit_sample_rows + excluded.resource_limit_sample_rows,
	tablespace_sample_rows = %s.tablespace_sample_rows + excluded.tablespace_sample_rows,
	asm_diskgroup_sample_rows = %s.asm_diskgroup_sample_rows + excluded.asm_diskgroup_sample_rows,
	system_counter_sample_rows = %s.system_counter_sample_rows + excluded.system_counter_sample_rows,
	wait_class_sample_rows = %s.wait_class_sample_rows + excluded.wait_class_sample_rows,
	system_metric_sample_rows = %s.system_metric_sample_rows + excluded.system_metric_sample_rows,
	dataguard_destination_rows = %s.dataguard_destination_rows + excluded.dataguard_destination_rows,
	dataguard_lag_rows = %s.dataguard_lag_rows + excluded.dataguard_lag_rows,
	dataguard_process_rows = %s.dataguard_process_rows + excluded.dataguard_process_rows,
	scrape_status_rows = %s.scrape_status_rows + excluded.scrape_status_rows,
	first_sample_at = least(%s.first_sample_at, excluded.first_sample_at),
	last_sample_at = greatest(%s.last_sample_at, excluded.last_sample_at),
	last_sql_sample_at = greatest(%s.last_sql_sample_at, excluded.last_sql_sample_at),
	last_session_sample_at = greatest(%s.last_session_sample_at, excluded.last_session_sample_at),
	last_database_activity_sample_at = greatest(%s.last_database_activity_sample_at, excluded.last_database_activity_sample_at),
	last_flushed_at = greatest(%s.last_flushed_at, excluded.last_flushed_at)`,
		table, table, table, table, table, table, table, table, table,
		table, table, table, table, table, table, table, table, table,
		table, table, table, table, table, table, table, table, table)
	batch := &pgx.Batch{}
	for _, key := range keys {
		value := counts[key]
		batch.Queue(query,
			key.day, key.database, value.additionalMetricRows, value.sqlSampleRows,
			value.sqlTextWrites, value.sqlCursorMetadataWrites, value.sqlPlanOperationWrites, value.sessionSampleRows,
			value.blockingSessionSampleRows, value.databaseActivitySampleRows,
			value.databaseStatusSampleRows, value.instanceSampleRows, value.resourceLimitSampleRows,
			value.tablespaceSampleRows, value.asmDiskgroupSampleRows, value.systemCounterSampleRows,
			value.waitClassSampleRows, value.systemMetricSampleRows, value.dataGuardDestinationRows,
			value.dataGuardLagRows, value.dataGuardProcessRows, value.scrapeStatusRows,
			nullableTime(value.firstSampleAt), nullableTime(value.lastSampleAt), nullableTime(value.lastSQLSampleAt),
			nullableTime(value.lastSessionSampleAt), nullableTime(value.lastDatabaseActivitySampleAt), flushedAt)
	}
	results := tx.SendBatch(ctx, batch)
	for range keys {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return fmt.Errorf("upsert repository ingestion accounting: %w", err)
		}
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("close repository ingestion batch: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit repository ingestion transaction: %w", err)
	}
	return nil
}

func nullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value
}

type sqlTextKey struct {
	database string
	sqlID    string
}

type sqlTextRecord struct {
	fullText  string
	firstSeen time.Time
	lastSeen  time.Time
}

func (s *Sink) writeSQLTexts(ctx context.Context, tx pgx.Tx, performance collector.PerformanceSamples) error {
	texts, references := collectSQLTextUpdates(performance)

	if len(texts) > 0 {
		insertSQL := fmt.Sprintf(`insert into %s as existing (
			source_database, sql_id, sql_fulltext, first_seen_at, last_text_seen_at, last_referenced_at
		) values ($1, $2, $3, $4, $5, $5)
		on conflict (source_database, sql_id) do update set
			sql_fulltext = case
				when excluded.last_text_seen_at >= existing.last_text_seen_at then excluded.sql_fulltext
				else existing.sql_fulltext
			end,
			first_seen_at = least(existing.first_seen_at, excluded.first_seen_at),
			last_text_seen_at = greatest(existing.last_text_seen_at, excluded.last_text_seen_at),
			last_referenced_at = greatest(existing.last_referenced_at, excluded.last_referenced_at)`,
			s.sqlTextsTable.Sanitize())
		batch := &pgx.Batch{}
		for key, record := range texts {
			batch.Queue(insertSQL, key.database, key.sqlID, record.fullText, record.firstSeen, record.lastSeen)
		}
		results := tx.SendBatch(ctx, batch)
		for range texts {
			if _, err := results.Exec(); err != nil {
				_ = results.Close()
				return fmt.Errorf("upsert SQL full text: %w", err)
			}
		}
		if err := results.Close(); err != nil {
			return fmt.Errorf("close SQL full text upsert batch: %w", err)
		}
	}

	if len(references) == 0 {
		return nil
	}
	databases := make([]string, 0, len(references))
	sqlIDs := make([]string, 0, len(references))
	seenAt := make([]time.Time, 0, len(references))
	for key, referencedAt := range references {
		databases = append(databases, key.database)
		sqlIDs = append(sqlIDs, key.sqlID)
		seenAt = append(seenAt, referencedAt)
	}
	updateSQL := fmt.Sprintf(`update %s as texts
	set last_referenced_at = greatest(texts.last_referenced_at, refs.referenced_at)
	from unnest($1::text[], $2::text[], $3::timestamptz[])
		as refs(source_database, sql_id, referenced_at)
	where texts.source_database = refs.source_database
		and texts.sql_id = refs.sql_id`, s.sqlTextsTable.Sanitize())
	if _, err := tx.Exec(ctx, updateSQL, databases, sqlIDs, seenAt); err != nil {
		return fmt.Errorf("update SQL text references: %w", err)
	}
	return nil
}

func collectSQLTextUpdates(performance collector.PerformanceSamples) (map[sqlTextKey]sqlTextRecord, map[sqlTextKey]time.Time) {
	texts := make(map[sqlTextKey]sqlTextRecord)
	references := make(map[sqlTextKey]time.Time)
	addReference := func(database, sqlID string, seenAt time.Time) {
		if strings.TrimSpace(database) == "" || strings.TrimSpace(sqlID) == "" || seenAt.IsZero() {
			return
		}
		key := sqlTextKey{database: database, sqlID: sqlID}
		if previous, ok := references[key]; !ok || seenAt.After(previous) {
			references[key] = seenAt
		}
	}
	addOptionalReference := func(database string, sqlID *string, seenAt time.Time) {
		if sqlID != nil {
			addReference(database, *sqlID, seenAt)
		}
	}

	for _, sample := range performance.SQL {
		addReference(sample.Database, sample.SQLID, sample.CollectedAt)
		if sample.SQLFullText == nil {
			continue
		}
		key := sqlTextKey{database: sample.Database, sqlID: sample.SQLID}
		record, ok := texts[key]
		if !ok {
			texts[key] = sqlTextRecord{fullText: *sample.SQLFullText, firstSeen: sample.CollectedAt, lastSeen: sample.CollectedAt}
			continue
		}
		if sample.CollectedAt.Before(record.firstSeen) {
			record.firstSeen = sample.CollectedAt
		}
		if !sample.CollectedAt.Before(record.lastSeen) {
			record.fullText = *sample.SQLFullText
			record.lastSeen = sample.CollectedAt
		}
		texts[key] = record
	}
	for _, sample := range performance.SQLTexts {
		addReference(sample.Database, sample.SQLID, sample.CollectedAt)
		key := sqlTextKey{database: sample.Database, sqlID: sample.SQLID}
		record, ok := texts[key]
		if !ok {
			texts[key] = sqlTextRecord{fullText: sample.SQLFullText, firstSeen: sample.CollectedAt, lastSeen: sample.CollectedAt}
			continue
		}
		if sample.CollectedAt.Before(record.firstSeen) {
			record.firstSeen = sample.CollectedAt
		}
		if !sample.CollectedAt.Before(record.lastSeen) {
			record.fullText = sample.SQLFullText
			record.lastSeen = sample.CollectedAt
		}
		texts[key] = record
	}
	for _, sample := range performance.Sessions {
		addOptionalReference(sample.Database, sample.SQLID, sample.CollectedAt)
		addOptionalReference(sample.Database, sample.PrevSQLID, sample.CollectedAt)
	}
	for _, sample := range performance.BlockingSessions {
		addOptionalReference(sample.Database, sample.SQLID, sample.CollectedAt)
		addOptionalReference(sample.Database, sample.BlockingSQLID, sample.CollectedAt)
	}
	for _, sample := range performance.DatabaseActivity {
		addOptionalReference(sample.Database, sample.SQLID, sample.CollectedAt)
		addOptionalReference(sample.Database, sample.TopLevelSQLID, sample.CollectedAt)
	}
	return texts, references
}

type sqlCursorMetadataKey struct {
	database      string
	instID        int64
	sqlID         string
	childNumber   int64
	planHashValue int64
}

func collectSQLCursorMetadata(samples []collector.SQLSample) map[sqlCursorMetadataKey]collector.SQLSample {
	metadata := make(map[sqlCursorMetadataKey]collector.SQLSample)
	for _, sample := range samples {
		if strings.TrimSpace(sample.Database) == "" || strings.TrimSpace(sample.SQLID) == "" ||
			sample.ChildNumber == nil || sample.PlanHashValue == nil || sample.CollectedAt.IsZero() {
			continue
		}
		key := sqlCursorMetadataKey{
			database:      sample.Database,
			instID:        sample.InstID,
			sqlID:         sample.SQLID,
			childNumber:   *sample.ChildNumber,
			planHashValue: *sample.PlanHashValue,
		}
		if current, ok := metadata[key]; !ok || sample.CollectedAt.After(current.CollectedAt) {
			metadata[key] = sample
		}
	}
	return metadata
}

func (s *Sink) writeSQLCursorMetadata(ctx context.Context, tx pgx.Tx, samples []collector.SQLSample) error {
	metadata := collectSQLCursorMetadata(samples)
	if len(metadata) == 0 {
		return nil
	}

	query := fmt.Sprintf(`insert into %s as existing (
		source_database, inst_id, sql_id, child_number, plan_hash_value,
		parsing_schema_name, module, first_seen_at, last_seen_at
	) values ($1, $2, $3, $4, $5, $6, $7, $8, $8)
	on conflict (source_database, inst_id, sql_id, child_number, plan_hash_value)
	do update set
		parsing_schema_name = case
			when excluded.last_seen_at >= existing.last_seen_at then excluded.parsing_schema_name
			else existing.parsing_schema_name
		end,
		module = case
			when excluded.last_seen_at >= existing.last_seen_at then excluded.module
			else existing.module
		end,
		first_seen_at = least(existing.first_seen_at, excluded.first_seen_at),
		last_seen_at = greatest(existing.last_seen_at, excluded.last_seen_at)
	where existing.last_seen_at < ((excluded.last_seen_at at time zone 'UTC')::date at time zone 'UTC')
		or (excluded.last_seen_at >= existing.last_seen_at and (
			existing.parsing_schema_name is distinct from excluded.parsing_schema_name
			or existing.module is distinct from excluded.module
		))`, s.sqlCursorMetadataTable.Sanitize())

	batch := &pgx.Batch{}
	for key, sample := range metadata {
		batch.Queue(query,
			key.database, key.instID, key.sqlID, key.childNumber, key.planHashValue,
			sample.ParsingSchemaName, sample.Module, sample.CollectedAt,
		)
	}
	results := tx.SendBatch(ctx, batch)
	for range metadata {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return fmt.Errorf("upsert SQL cursor metadata: %w", err)
		}
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("close SQL cursor metadata upsert batch: %w", err)
	}
	return nil
}

type sqlPlanReferenceKey struct {
	database      string
	instID        int64
	sqlID         string
	childNumber   int64
	planHashValue int64
}

func (s *Sink) writeSQLPlans(ctx context.Context, tx pgx.Tx, performance collector.PerformanceSamples) error {
	if len(performance.SQLPlans) > 0 {
		insertSQL := fmt.Sprintf(`insert into %s as existing (
			source_database, inst_id, sql_id, child_number, plan_hash_value, plan_line_id,
			parent_id, depth, position, operation, options, object_owner, object_name, object_type,
			optimizer, cost, cardinality, bytes, cpu_cost, io_cost, temp_space, partition_start,
			partition_stop, access_predicates, filter_predicates, first_seen_at, last_seen_at, last_referenced_at
		) values (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
			$15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $26, $26
		)
		on conflict (source_database, inst_id, sql_id, child_number, plan_hash_value, plan_line_id)
		do update set
			parent_id = excluded.parent_id,
			depth = excluded.depth,
			position = excluded.position,
			operation = excluded.operation,
			options = excluded.options,
			object_owner = excluded.object_owner,
			object_name = excluded.object_name,
			object_type = excluded.object_type,
			optimizer = excluded.optimizer,
			cost = excluded.cost,
			cardinality = excluded.cardinality,
			bytes = excluded.bytes,
			cpu_cost = excluded.cpu_cost,
			io_cost = excluded.io_cost,
			temp_space = excluded.temp_space,
			partition_start = excluded.partition_start,
			partition_stop = excluded.partition_stop,
			access_predicates = excluded.access_predicates,
			filter_predicates = excluded.filter_predicates,
			first_seen_at = least(existing.first_seen_at, excluded.first_seen_at),
			last_seen_at = greatest(existing.last_seen_at, excluded.last_seen_at),
			last_referenced_at = greatest(existing.last_referenced_at, excluded.last_referenced_at)`,
			s.sqlPlansTable.Sanitize())
		batch := &pgx.Batch{}
		for _, plan := range performance.SQLPlans {
			batch.Queue(insertSQL,
				plan.Database, plan.InstID, plan.SQLID, plan.ChildNumber, plan.PlanHashValue, plan.PlanLineID,
				plan.ParentID, plan.Depth, plan.Position, plan.Operation, plan.Options, plan.ObjectOwner,
				plan.ObjectName, plan.ObjectType, plan.Optimizer, plan.Cost, plan.Cardinality, plan.Bytes,
				plan.CPUCost, plan.IOCost, plan.TempSpace, plan.PartitionStart, plan.PartitionStop,
				plan.AccessPredicates, plan.FilterPredicates, plan.CollectedAt,
			)
		}
		results := tx.SendBatch(ctx, batch)
		for range performance.SQLPlans {
			if _, err := results.Exec(); err != nil {
				_ = results.Close()
				return fmt.Errorf("upsert SQL plan operation: %w", err)
			}
		}
		if err := results.Close(); err != nil {
			return fmt.Errorf("close SQL plan upsert batch: %w", err)
		}
	}

	referenceSamples := make([]collector.SQLSample, 0, len(performance.SQL)+len(performance.SQLDetails))
	referenceSamples = append(referenceSamples, performance.SQL...)
	referenceSamples = append(referenceSamples, performance.SQLDetails...)
	references := collectSQLPlanReferences(referenceSamples)
	if len(references) == 0 {
		return nil
	}
	databases := make([]string, 0, len(references))
	instIDs := make([]int64, 0, len(references))
	sqlIDs := make([]string, 0, len(references))
	childNumbers := make([]int64, 0, len(references))
	planHashValues := make([]int64, 0, len(references))
	referencedAt := make([]time.Time, 0, len(references))
	for key, seenAt := range references {
		databases = append(databases, key.database)
		instIDs = append(instIDs, key.instID)
		sqlIDs = append(sqlIDs, key.sqlID)
		childNumbers = append(childNumbers, key.childNumber)
		planHashValues = append(planHashValues, key.planHashValue)
		referencedAt = append(referencedAt, seenAt)
	}
	updateSQL := fmt.Sprintf(`update %s as plans
	set last_referenced_at = greatest(plans.last_referenced_at, refs.referenced_at)
	from unnest($1::text[], $2::bigint[], $3::text[], $4::bigint[], $5::bigint[], $6::timestamptz[])
		as refs(source_database, inst_id, sql_id, child_number, plan_hash_value, referenced_at)
	where plans.source_database = refs.source_database
		and plans.inst_id = refs.inst_id
		and plans.sql_id = refs.sql_id
		and plans.child_number = refs.child_number
		and plans.plan_hash_value = refs.plan_hash_value`, s.sqlPlansTable.Sanitize())
	if _, err := tx.Exec(ctx, updateSQL, databases, instIDs, sqlIDs, childNumbers, planHashValues, referencedAt); err != nil {
		return fmt.Errorf("update SQL plan references: %w", err)
	}
	return nil
}

func collectSQLPlanReferences(samples []collector.SQLSample) map[sqlPlanReferenceKey]time.Time {
	references := make(map[sqlPlanReferenceKey]time.Time)
	for _, sample := range samples {
		if sample.ChildNumber == nil || sample.PlanHashValue == nil || *sample.PlanHashValue <= 0 {
			continue
		}
		key := sqlPlanReferenceKey{
			database:      sample.Database,
			instID:        sample.InstID,
			sqlID:         sample.SQLID,
			childNumber:   *sample.ChildNumber,
			planHashValue: *sample.PlanHashValue,
		}
		if previous, ok := references[key]; !ok || sample.CollectedAt.After(previous) {
			references[key] = sample.CollectedAt
		}
	}
	return references
}

func (s *Sink) writeSQLSamples(ctx context.Context, tx pgx.Tx, samples []collector.SQLSample) error {
	if len(samples) == 0 {
		return nil
	}
	rows := make([][]any, 0, len(samples))
	for _, sample := range samples {
		rows = append(rows, []any{
			sample.CollectedAt,
			sample.Database,
			sample.InstID,
			sample.SQLID,
			sample.ChildNumber,
			sample.PlanHashValue,
			sample.ParsingSchemaName,
			sample.Module,
			sample.Executions,
			sample.ElapsedTimeMicro,
			sample.CPUTimeMicro,
			sample.UserIOWaitMicro,
			sample.ApplicationWaitMicro,
			sample.ConcurrencyWaitMicro,
			sample.ClusterWaitMicro,
			sample.BufferGets,
			sample.DiskReads,
			sample.DirectWrites,
			sample.RowsProcessed,
			sample.Fetches,
			sample.Loads,
			sample.Invalidations,
			sample.ParseCalls,
			sample.LastActiveTime,
		})
	}

	if _, err := tx.CopyFrom(ctx, s.sqlSamplesTable, []string{
		"collected_at", "source_database", "inst_id", "sql_id", "child_number", "plan_hash_value",
		"parsing_schema_name", "module", "executions", "elapsed_time_micro", "cpu_time_micro", "user_io_wait_micro",
		"application_wait_micro", "concurrency_wait_micro", "cluster_wait_micro", "buffer_gets", "disk_reads",
		"direct_writes", "rows_processed", "fetches", "loads", "invalidations", "parse_calls", "last_active_time",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy sql samples: %w", err)
	}
	return nil
}

func (s *Sink) writeSessionSamples(ctx context.Context, tx pgx.Tx, samples []collector.SessionSample) error {
	if len(samples) == 0 {
		return nil
	}
	rows := make([][]any, 0, len(samples))
	for _, sample := range samples {
		rows = append(rows, []any{
			sample.CollectedAt,
			sample.Database,
			sample.InstID,
			sample.SID,
			sample.SerialNumber,
			sample.Username,
			sample.Status,
			sample.SQLID,
			sample.SQLChildNumber,
			sample.PrevSQLID,
			sample.Event,
			sample.WaitClass,
			sample.State,
			sample.SecondsInWait,
			sample.BlockingInstance,
			sample.BlockingSession,
			sample.Machine,
			sample.Program,
			sample.Module,
			sample.Action,
			sample.ServiceName,
			sample.LogonTime,
		})
	}

	if _, err := tx.CopyFrom(ctx, s.sessionSamplesTable, []string{
		"collected_at", "source_database", "inst_id", "sid", "serial_number", "username", "status",
		"sql_id", "sql_child_number", "prev_sql_id", "event", "wait_class", "state", "seconds_in_wait",
		"blocking_instance", "blocking_session", "machine", "program", "module", "action", "service_name",
		"logon_time",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy session samples: %w", err)
	}
	return nil
}

func (s *Sink) writeBlockingSessionSamples(ctx context.Context, tx pgx.Tx, samples []collector.BlockingSessionSample) error {
	if len(samples) == 0 {
		return nil
	}
	rows := make([][]any, 0, len(samples))
	for _, sample := range samples {
		rows = append(rows, []any{
			sample.CollectedAt,
			sample.Database,
			sample.InstID,
			sample.SID,
			sample.SerialNumber,
			sample.Username,
			sample.SQLID,
			sample.Event,
			sample.WaitClass,
			sample.BlockingInstance,
			sample.BlockingSession,
			sample.BlockingUsername,
			sample.BlockingSQLID,
			sample.BlockingEvent,
		})
	}

	if _, err := tx.CopyFrom(ctx, s.blockingSessionsTable, []string{
		"collected_at", "source_database", "inst_id", "sid", "serial_number", "username", "sql_id",
		"event", "wait_class", "blocking_instance", "blocking_session", "blocking_username", "blocking_sql_id",
		"blocking_event",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy blocking session samples: %w", err)
	}
	return nil
}

func (s *Sink) writeDatabaseActivitySamples(ctx context.Context, tx pgx.Tx, samples []collector.DatabaseActivitySample) error {
	if len(samples) == 0 {
		return nil
	}

	table := s.databaseActivityTable.Sanitize()
	insertSQL := fmt.Sprintf(`insert into %s (
		collected_at,
		source_database,
		sample_id,
		sample_time,
		inst_id,
		session_id,
		session_serial_number,
		session_type,
		user_id,
		sql_id,
		sql_child_number,
		sql_exec_id,
		sql_exec_start,
		top_level_sql_id,
		session_state,
		event,
		wait_class,
		wait_time_micro,
		time_waited_micro,
		blocking_session,
		blocking_session_serial_number,
		blocking_inst_id,
		current_object_id,
		current_file_number,
		current_block_number,
		program,
		module,
		action,
		machine,
		pga_allocated,
		temp_space_allocated,
		con_id,
		sample_source,
		sample_duration_micro,
		sql_plan_hash_value,
		sql_full_plan_hash_value,
		sql_plan_line_id,
		service_hash,
		service_name,
		client_identifier
	) values (
		$1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
		$11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
		$21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
		$31, $32, $33, $34, $35, $36, $37, $38, $39, $40
	) on conflict do nothing`, table)

	batch := &pgx.Batch{}
	for _, sample := range samples {
		batch.Queue(insertSQL,
			sample.CollectedAt,
			sample.Database,
			sample.SampleID,
			sample.SampleTime,
			sample.InstID,
			sample.SessionID,
			sample.SessionSerialNumber,
			sample.SessionType,
			sample.UserID,
			sample.SQLID,
			sample.SQLChildNumber,
			sample.SQLExecID,
			sample.SQLExecStart,
			sample.TopLevelSQLID,
			sample.SessionState,
			sample.Event,
			sample.WaitClass,
			sample.WaitTimeMicro,
			sample.TimeWaitedMicro,
			sample.BlockingSession,
			sample.BlockingSessionSerial,
			sample.BlockingInstID,
			sample.CurrentObjectID,
			sample.CurrentFileNumber,
			sample.CurrentBlockNumber,
			sample.Program,
			sample.Module,
			sample.Action,
			sample.Machine,
			sample.PGAAllocated,
			sample.TempSpaceAllocated,
			sample.ConID,
			sample.SampleSource,
			sample.SampleDurationMicro,
			sample.SQLPlanHashValue,
			sample.SQLFullPlanHashValue,
			sample.SQLPlanLineID,
			sample.ServiceHash,
			sample.ServiceName,
			sample.ClientIdentifier,
		)
	}

	results := tx.SendBatch(ctx, batch)
	defer results.Close()
	for range samples {
		if _, err := results.Exec(); err != nil {
			return fmt.Errorf("insert database activity samples: %w", err)
		}
	}
	return nil
}

func copyRows(
	ctx context.Context,
	tx pgx.Tx,
	table pgx.Identifier,
	columns []string,
	rows [][]any,
	description string,
) error {
	if len(rows) == 0 {
		return nil
	}
	if _, err := tx.CopyFrom(ctx, table, columns, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy %s: %w", description, err)
	}
	return nil
}

func (s *Sink) writeOperationalSamples(ctx context.Context, tx pgx.Tx, samples collector.OperationalSamples) error {
	rows := make([][]any, 0, len(samples.DatabaseStatus))
	for _, sample := range samples.DatabaseStatus {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.InstanceName,
			sample.InstanceStatus, sample.DatabaseStatus, sample.StartupTime, sample.OpenMode,
			sample.DatabaseRole, sample.CDB, sample.ConID, sample.ConName, sample.PlatformName,
			sample.DBID, sample.DBUniqueName, sample.DatabaseProduct, sample.DatabaseEdition,
			sample.DatabaseVersion, sample.DatabaseVersionFull, sample.ProtectionMode,
			sample.ProtectionLevel,
		})
	}
	if err := copyRows(ctx, tx, s.databaseStatusTable, []string{
		"collected_at", "source_database", "inst_id", "instance_name", "instance_status",
		"database_status", "startup_time", "open_mode", "database_role", "cdb", "con_id",
		"con_name", "platform_name", "dbid", "db_unique_name", "database_product",
		"database_edition", "database_version", "database_version_full", "protection_mode",
		"protection_level",
	}, rows, "database status samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.Instances))
	for _, sample := range samples.Instances {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.UserSessions,
			sample.ActiveUserSessions, sample.BackgroundSessions, sample.ProcessCount,
			sample.CPUCount, sample.SGAMaxBytes, sample.PGAAggregateLimit,
			sample.SGAAllocatedBytes, sample.PGAAllocatedBytes, sample.PGAMaxAllocatedBytes,
		})
	}
	if err := copyRows(ctx, tx, s.instanceTable, []string{
		"collected_at", "source_database", "inst_id", "user_sessions", "active_user_sessions",
		"background_sessions", "process_count", "cpu_count", "sga_max_bytes", "pga_aggregate_limit",
		"sga_allocated_bytes", "pga_allocated_bytes", "pga_max_allocated_bytes",
	}, rows, "instance samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.ResourceLimits))
	for _, sample := range samples.ResourceLimits {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.ResourceName,
			sample.CurrentValue, sample.MaxValue, sample.InitialLimit, sample.LimitValue,
			sample.LimitUnlimited,
		})
	}
	if err := copyRows(ctx, tx, s.resourceLimitTable, []string{
		"collected_at", "source_database", "inst_id", "resource_name", "current_value",
		"max_value", "initial_limit", "limit_value", "limit_unlimited",
	}, rows, "resource limit samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.Tablespaces))
	for _, sample := range samples.Tablespaces {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.Tablespace, sample.Contents,
			sample.UsedBytes, sample.FreeBytes, sample.MaxBytes, sample.UsedPercent,
			sample.AllocatedBytes,
		})
	}
	if err := copyRows(ctx, tx, s.tablespaceTable, []string{
		"collected_at", "source_database", "tablespace_name", "contents", "used_bytes",
		"free_bytes", "max_bytes", "used_percent", "allocated_bytes",
	}, rows, "tablespace samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.ASMDiskgroups))
	for _, sample := range samples.ASMDiskgroups {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.Name,
			sample.TotalBytes, sample.FreeBytes, sample.UsableBytes,
		})
	}
	if err := copyRows(ctx, tx, s.asmDiskgroupTable, []string{
		"collected_at", "source_database", "inst_id", "diskgroup_name", "total_bytes",
		"free_bytes", "usable_bytes",
	}, rows, "ASM diskgroup samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.SystemCounters))
	for _, sample := range samples.SystemCounters {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.ConID, sample.StatName,
			sample.CumulativeValue, sample.DeltaValue, sample.IntervalSeconds, sample.CounterReset,
		})
	}
	if err := copyRows(ctx, tx, s.systemCounterTable, []string{
		"collected_at", "source_database", "inst_id", "con_id", "stat_name", "cumulative_value",
		"delta_value", "interval_seconds", "counter_reset",
	}, rows, "system counter samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.WaitClasses))
	for _, sample := range samples.WaitClasses {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.ConID, sample.WaitClass,
			sample.CumulativeWaitMicro, sample.DeltaWaitMicro, sample.IntervalSeconds, sample.CounterReset,
		})
	}
	if err := copyRows(ctx, tx, s.waitClassTable, []string{
		"collected_at", "source_database", "inst_id", "con_id", "wait_class",
		"cumulative_wait_micro", "delta_wait_micro", "interval_seconds", "counter_reset",
	}, rows, "wait class samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.SystemMetrics))
	for _, sample := range samples.SystemMetrics {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.ConID,
			sample.MetricName, sample.Value, sample.Unit,
		})
	}
	if err := copyRows(ctx, tx, s.systemMetricTable, []string{
		"collected_at", "source_database", "inst_id", "con_id", "metric_name", "value", "unit",
	}, rows, "system metric samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.DataGuardDestinations))
	for _, sample := range samples.DataGuardDestinations {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.DestID,
			sample.DestinationName, sample.Target, sample.Destination, sample.Status,
			sample.TransmitMode, sample.Affirm, sample.ValidNow, sample.DBUniqueName,
			sample.DestinationType, sample.DatabaseMode, sample.RecoveryMode,
			sample.ProtectionMode, sample.Synchronized, sample.SynchronizationStatus,
			sample.GapStatus, sample.ArchivedThread, sample.ArchivedSequence,
			sample.AppliedThread, sample.AppliedSequence, sample.AppliedSCN, sample.Error,
		})
	}
	if err := copyRows(ctx, tx, s.dataGuardDestinationTable, []string{
		"collected_at", "source_database", "inst_id", "dest_id", "destination_name",
		"target", "destination", "status", "transmit_mode", "affirm", "valid_now",
		"db_unique_name", "destination_type", "database_mode", "recovery_mode",
		"protection_mode", "synchronized", "synchronization_status", "gap_status",
		"archived_thread", "archived_sequence", "applied_thread", "applied_sequence",
		"applied_scn", "error_message",
	}, rows, "Data Guard destination samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.DataGuardLag))
	for _, sample := range samples.DataGuardLag {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.DatabaseRole,
			sample.TransportLagSeconds, sample.ApplyLagSeconds, sample.ApplyFinishTimeSeconds,
			sample.EstimatedStartupSeconds, sample.TimeComputed, sample.DatumTime,
			sample.DatumAgeSeconds,
		})
	}
	if err := copyRows(ctx, tx, s.dataGuardLagTable, []string{
		"collected_at", "source_database", "database_role", "transport_lag_seconds",
		"apply_lag_seconds", "apply_finish_time_seconds", "estimated_startup_seconds",
		"time_computed", "datum_time", "datum_age_seconds",
	}, rows, "Data Guard lag samples"); err != nil {
		return err
	}

	rows = make([][]any, 0, len(samples.DataGuardProcesses))
	for _, sample := range samples.DataGuardProcesses {
		rows = append(rows, []any{
			sample.CollectedAt, sample.Database, sample.InstID, sample.DatabaseRole,
			sample.ApplyProcesses, sample.TransportProcesses, sample.ApplyStatus,
			sample.ThreadNumber, sample.SequenceNumber,
		})
	}
	return copyRows(ctx, tx, s.dataGuardProcessTable, []string{
		"collected_at", "source_database", "inst_id", "database_role", "apply_processes",
		"transport_processes", "apply_status", "thread_number", "sequence_number",
	}, rows, "Data Guard process samples")
}

func (s *Sink) writeScrapeStatuses(ctx context.Context, tx pgx.Tx, statuses []collector.ScrapeStatusSample) error {
	rows := make([][]any, 0, len(statuses))
	for _, status := range statuses {
		rows = append(rows, []any{
			status.CollectedAt, status.Database, status.Collector, status.Success,
			status.DurationSeconds, status.SampleCount, status.ErrorMessage,
		})
	}
	if err := copyRows(ctx, tx, s.scrapeStatusTable, []string{
		"collected_at", "source_database", "collector", "success", "duration_seconds",
		"sample_count", "error_message",
	}, rows, "scrape status samples"); err != nil {
		return err
	}
	if len(statuses) == 0 {
		return nil
	}

	query := fmt.Sprintf(`
insert into %s (
	collected_at, source_database, collector, success, duration_seconds, sample_count, error_message
)
values ($1, $2, $3, $4, $5, $6, $7)
on conflict (source_database, collector) do update set
	collected_at = excluded.collected_at,
	success = excluded.success,
	duration_seconds = excluded.duration_seconds,
	sample_count = excluded.sample_count,
	error_message = excluded.error_message
where excluded.collected_at >= %s.collected_at`,
		s.latestScrapeStatusTable.Sanitize(), s.latestScrapeStatusTable.Sanitize())
	batch := &pgx.Batch{}
	for _, status := range statuses {
		batch.Queue(query,
			status.CollectedAt, status.Database, status.Collector, status.Success,
			status.DurationSeconds, status.SampleCount, status.ErrorMessage)
	}
	results := tx.SendBatch(ctx, batch)
	for range statuses {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return fmt.Errorf("upsert latest scrape status: %w", err)
		}
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("close latest scrape status batch: %w", err)
	}
	return nil
}

func (s *Sink) ensureWritePartitions(ctx context.Context, tx pgx.Tx, batch collector.SampleBatch, runtimeSamples []collector.RuntimeSample) error {
	samples := batch.AdditionalMetrics
	performance := batch.Performance
	metricTimes := make([]time.Time, 0, len(samples))
	for _, sample := range samples {
		metricTimes = append(metricTimes, sample.CollectedAt)
	}
	if err := ensureDailyPartitions(ctx, tx, s.samplesTable, metricTimes); err != nil {
		return fmt.Errorf("ensure metric sample partitions: %w", err)
	}

	sqlTimes := make([]time.Time, 0, len(performance.SQL))
	for _, sample := range performance.SQL {
		sqlTimes = append(sqlTimes, sample.CollectedAt)
	}
	if err := ensureDailyPartitions(ctx, tx, s.sqlSamplesTable, sqlTimes); err != nil {
		return fmt.Errorf("ensure sql sample partitions: %w", err)
	}

	sessionTimes := make([]time.Time, 0, len(performance.Sessions))
	for _, sample := range performance.Sessions {
		sessionTimes = append(sessionTimes, sample.CollectedAt)
	}
	if err := ensureDailyPartitions(ctx, tx, s.sessionSamplesTable, sessionTimes); err != nil {
		return fmt.Errorf("ensure session sample partitions: %w", err)
	}

	blockingSessionTimes := make([]time.Time, 0, len(performance.BlockingSessions))
	for _, sample := range performance.BlockingSessions {
		blockingSessionTimes = append(blockingSessionTimes, sample.CollectedAt)
	}
	if err := ensureDailyPartitions(ctx, tx, s.blockingSessionsTable, blockingSessionTimes); err != nil {
		return fmt.Errorf("ensure blocking session sample partitions: %w", err)
	}

	activityTimes := make([]time.Time, 0, len(performance.DatabaseActivity))
	for _, sample := range performance.DatabaseActivity {
		activityTimes = append(activityTimes, sample.SampleTime)
	}
	if err := ensureDailyPartitions(ctx, tx, s.databaseActivityTable, activityTimes); err != nil {
		return fmt.Errorf("ensure database activity sample partitions: %w", err)
	}
	diagnosticTimes := collectedTimes(batch.DiagnosticEvents, func(v collector.DiagnosticAlertEvent) time.Time {
		return v.EventTime
	})
	if err := ensureDailyPartitions(ctx, tx, s.diagnosticEventsTable, diagnosticTimes); err != nil {
		return fmt.Errorf("ensure Oracle diagnostic event partitions: %w", err)
	}
	// The incident link is partitioned on the same event_time, so it expires
	// together with the evidence it refers to.
	if err := ensureDailyPartitions(ctx, tx, s.harmIncidentEventsTable, diagnosticTimes); err != nil {
		return fmt.Errorf("ensure HARM incident link partitions: %w", err)
	}

	operationalTables := []struct {
		table pgx.Identifier
		times []time.Time
	}{
		{table: s.databaseStatusTable, times: collectedTimes(batch.Operational.DatabaseStatus, func(v collector.DatabaseStatusSample) time.Time { return v.CollectedAt })},
		{table: s.instanceTable, times: collectedTimes(batch.Operational.Instances, func(v collector.InstanceSample) time.Time { return v.CollectedAt })},
		{table: s.resourceLimitTable, times: collectedTimes(batch.Operational.ResourceLimits, func(v collector.ResourceLimitSample) time.Time { return v.CollectedAt })},
		{table: s.tablespaceTable, times: collectedTimes(batch.Operational.Tablespaces, func(v collector.TablespaceSample) time.Time { return v.CollectedAt })},
		{table: s.asmDiskgroupTable, times: collectedTimes(batch.Operational.ASMDiskgroups, func(v collector.ASMDiskgroupSample) time.Time { return v.CollectedAt })},
		{table: s.systemCounterTable, times: collectedTimes(batch.Operational.SystemCounters, func(v collector.SystemCounterSample) time.Time { return v.CollectedAt })},
		{table: s.waitClassTable, times: collectedTimes(batch.Operational.WaitClasses, func(v collector.WaitClassSample) time.Time { return v.CollectedAt })},
		{table: s.systemMetricTable, times: collectedTimes(batch.Operational.SystemMetrics, func(v collector.SystemMetricSample) time.Time { return v.CollectedAt })},
		{table: s.dataGuardDestinationTable, times: collectedTimes(batch.Operational.DataGuardDestinations, func(v collector.DataGuardDestinationSample) time.Time { return v.CollectedAt })},
		{table: s.dataGuardLagTable, times: collectedTimes(batch.Operational.DataGuardLag, func(v collector.DataGuardLagSample) time.Time { return v.CollectedAt })},
		{table: s.dataGuardProcessTable, times: collectedTimes(batch.Operational.DataGuardProcesses, func(v collector.DataGuardProcessSample) time.Time { return v.CollectedAt })},
		{table: s.scrapeStatusTable, times: collectedTimes(batch.ScrapeStatuses, func(v collector.ScrapeStatusSample) time.Time { return v.CollectedAt })},
	}
	for _, operationalTable := range operationalTables {
		if err := ensureDailyPartitions(ctx, tx, operationalTable.table, operationalTable.times); err != nil {
			return fmt.Errorf("ensure %s partitions: %w", operationalTable.table.Sanitize(), err)
		}
	}
	runtimeTimes := collectedTimes(runtimeSamples, func(v collector.RuntimeSample) time.Time { return v.ObservedAt })
	if err := ensureDailyPartitions(ctx, tx, s.runtimeSamplesTable, runtimeTimes); err != nil {
		return fmt.Errorf("ensure runtime sample partitions: %w", err)
	}

	return nil
}

func collectedTimes[T any](values []T, getTime func(T) time.Time) []time.Time {
	times := make([]time.Time, 0, len(values))
	for _, value := range values {
		times = append(times, getTime(value))
	}
	return times
}

func ensureDailyPartitions(ctx context.Context, tx pgx.Tx, parent pgx.Identifier, times []time.Time) error {
	days := map[time.Time]struct{}{}
	for _, value := range times {
		if value.IsZero() {
			continue
		}
		day := dayStartUTC(value)
		days[day] = struct{}{}
	}

	for day := range days {
		nextDay := day.AddDate(0, 0, 1)
		partition := partitionIdentifier(parent, day)
		ddl := fmt.Sprintf(
			"create table if not exists %s partition of %s for values from (%s) to (%s)",
			partition.Sanitize(),
			parent.Sanitize(),
			quoteTimestamp(day),
			quoteTimestamp(nextDay),
		)
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

func ensureRepositoryIngestPartitions(
	ctx context.Context,
	tx pgx.Tx,
	parent pgx.Identifier,
	times []time.Time,
) error {
	days := map[time.Time]struct{}{}
	for _, value := range times {
		if !value.IsZero() {
			days[dayStartUTC(value)] = struct{}{}
		}
	}
	for day := range days {
		nextDay := day.AddDate(0, 0, 1)
		partition := partitionIdentifier(parent, day)
		ddl := fmt.Sprintf(
			"create table if not exists %s partition of %s for values from (%s) to (%s) with (fillfactor = 70)",
			partition.Sanitize(), parent.Sanitize(), quoteTimestamp(day), quoteTimestamp(nextDay),
		)
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

func dayStartUTC(value time.Time) time.Time {
	year, month, day := value.UTC().Date()
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}

func partitionIdentifier(parent pgx.Identifier, day time.Time) pgx.Identifier {
	suffix := day.Format("2006_01_02")
	if len(parent) == 0 {
		return pgx.Identifier{"partition_" + suffix}
	}
	partition := append(pgx.Identifier(nil), parent...)
	partition[len(partition)-1] = partition[len(partition)-1] + "_" + suffix
	return partition
}

func quoteTimestamp(value time.Time) string {
	return "'" + value.UTC().Format("2006-01-02 15:04:05-07:00") + "'"
}

func (s *Sink) cleanupRetention(ctx context.Context) {
	if s.retention <= 0 {
		return
	}
	s.retentionMu.Lock()
	defer s.retentionMu.Unlock()
	if !s.lastRetentionCleanup.IsZero() && time.Since(s.lastRetentionCleanup) < time.Hour {
		return
	}
	s.lastRetentionCleanup = time.Now()
	cutoff := time.Now().UTC().Add(-s.retention)
	dropped, err := s.dropExpiredPartitions(ctx, cutoff)
	if err != nil {
		s.logger.Warn("Unable to clean PostgreSQL sample partitions", "error", err, "retention", s.retention.String())
		return
	}
	retentionCutoff := retentionDayCutoff(cutoff)
	deletedLatestStatuses, err := s.deleteExpiredLatestScrapeStatuses(ctx, retentionCutoff)
	if err != nil {
		s.logger.Warn("Unable to clean PostgreSQL latest scrape statuses", "error", err, "retention", s.retention.String())
		return
	}
	deletedLatestRuntime, err := s.deleteExpiredLatestRuntimeStatuses(ctx, retentionCutoff)
	if err != nil {
		s.logger.Warn("Unable to clean PostgreSQL latest runtime statuses", "error", err, "retention", s.retention.String())
		return
	}
	deletedSQLTexts, err := s.deleteExpiredSQLTexts(ctx, retentionCutoff)
	if err != nil {
		s.logger.Warn("Unable to clean PostgreSQL SQL texts", "error", err, "retention", s.retention.String())
		return
	}
	deletedSQLPlans, err := s.deleteExpiredSQLPlans(ctx, retentionCutoff)
	if err != nil {
		s.logger.Warn("Unable to clean PostgreSQL SQL plans", "error", err, "retention", s.retention.String())
		return
	}
	deletedSQLCursorMetadata, err := s.deleteExpiredSQLCursorMetadata(ctx, retentionCutoff)
	if err != nil {
		s.logger.Warn("Unable to clean PostgreSQL SQL cursor metadata", "error", err, "retention", s.retention.String())
		return
	}
	deletedIncidents, err := s.deleteExpiredResolvedIncidents(ctx)
	if err != nil {
		s.logger.Warn("Unable to clean resolved HARM incidents", "error", err,
			"resolved_retention", s.harmResolvedRetention.String())
		return
	}
	if dropped > 0 {
		s.logger.Info("Cleaned PostgreSQL sample partitions", "partitions_dropped", dropped, "retention", s.retention.String())
	}
	if deletedIncidents > 0 {
		s.logger.Info("Cleaned resolved HARM incidents", "incidents_deleted", deletedIncidents,
			"resolved_retention", s.harmResolvedRetention.String())
	}
	if deletedLatestStatuses > 0 {
		s.logger.Info("Cleaned PostgreSQL latest scrape statuses", "statuses_deleted", deletedLatestStatuses, "retention", s.retention.String())
	}
	if deletedLatestRuntime > 0 {
		s.logger.Info("Cleaned PostgreSQL latest runtime statuses", "statuses_deleted", deletedLatestRuntime, "retention", s.retention.String())
	}
	if deletedSQLTexts > 0 {
		s.logger.Info("Cleaned PostgreSQL SQL texts", "sql_texts_deleted", deletedSQLTexts, "retention", s.retention.String())
	}
	if deletedSQLPlans > 0 {
		s.logger.Info("Cleaned PostgreSQL SQL plans", "sql_plan_operations_deleted", deletedSQLPlans, "retention", s.retention.String())
	}
	if deletedSQLCursorMetadata > 0 {
		s.logger.Info("Cleaned PostgreSQL SQL cursor metadata", "sql_cursor_metadata_deleted", deletedSQLCursorMetadata, "retention", s.retention.String())
	}
}

// deleteExpiredResolvedIncidents removes resolved incidents whose raw evidence
// has already expired.
//
// Two conditions must both hold, and the second is what makes this safe. An
// incident is only deleted once no row in harm_incident_events still points at
// it, which happens when the daily partitions holding that evidence are
// dropped. Deleting an incident that evidence still references would leave the
// dashboards joining to nothing, and no amount of retention tuning could
// produce that state.
//
// History rows are removed first because they carry a foreign key to the
// incident. That is done explicitly rather than with ON DELETE CASCADE so the
// order is visible here instead of hidden in the schema.
func (s *Sink) deleteExpiredResolvedIncidents(ctx context.Context) (int64, error) {
	if s.harmResolvedRetention <= 0 {
		return 0, nil
	}
	cutoff := time.Now().UTC().Add(-s.harmResolvedRetention)
	incidents := s.harmIncidentsTable.Sanitize()
	links := s.harmIncidentEventsTable.Sanitize()

	expired := fmt.Sprintf(`select incident_id from %s i
where i.state = 'RESOLVED'
	and i.resolved_at is not null
	and i.resolved_at < $1
	and not exists (select 1 from %s l where l.incident_id = i.incident_id)`,
		incidents, links)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin resolved HARM incident cleanup: %w", err)
	}
	defer tx.Rollback(ctx)

	deleteHistory := fmt.Sprintf("delete from %s where incident_id in (%s)",
		s.harmHistoryTable.Sanitize(), expired)
	if _, err := tx.Exec(ctx, deleteHistory, cutoff); err != nil {
		return 0, fmt.Errorf("delete history of resolved HARM incidents: %w", err)
	}
	deleteIncidents := fmt.Sprintf("delete from %s where incident_id in (%s)", incidents, expired)
	result, err := tx.Exec(ctx, deleteIncidents, cutoff)
	if err != nil {
		return 0, fmt.Errorf("delete resolved HARM incidents older than %s: %w",
			cutoff.Format(time.RFC3339), err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit resolved HARM incident cleanup: %w", err)
	}
	return result.RowsAffected(), nil
}

func retentionDayCutoff(partitionCutoff time.Time) time.Time {
	return dayStartUTC(partitionCutoff)
}

func (s *Sink) deleteExpiredLatestScrapeStatuses(ctx context.Context, cutoff time.Time) (int64, error) {
	query := fmt.Sprintf("delete from %s where collected_at < $1", s.latestScrapeStatusTable.Sanitize())
	result, err := s.pool.Exec(ctx, query, cutoff)
	if err != nil {
		return 0, fmt.Errorf("delete latest scrape statuses older than %s: %w", cutoff.Format(time.RFC3339), err)
	}
	return result.RowsAffected(), nil
}

func (s *Sink) deleteExpiredLatestRuntimeStatuses(ctx context.Context, cutoff time.Time) (int64, error) {
	query := fmt.Sprintf("delete from %s where observed_at < $1", s.latestRuntimeStatusTable.Sanitize())
	result, err := s.pool.Exec(ctx, query, cutoff)
	if err != nil {
		return 0, fmt.Errorf("delete latest runtime statuses older than %s: %w", cutoff.Format(time.RFC3339), err)
	}
	return result.RowsAffected(), nil
}

func (s *Sink) deleteExpiredSQLTexts(ctx context.Context, cutoff time.Time) (int64, error) {
	query := fmt.Sprintf("delete from %s where last_referenced_at < $1", s.sqlTextsTable.Sanitize())
	result, err := s.pool.Exec(ctx, query, cutoff)
	if err != nil {
		return 0, fmt.Errorf("delete SQL texts last referenced before %s: %w", cutoff.Format(time.RFC3339), err)
	}
	return result.RowsAffected(), nil
}

func (s *Sink) deleteExpiredSQLPlans(ctx context.Context, cutoff time.Time) (int64, error) {
	query := fmt.Sprintf("delete from %s where last_referenced_at < $1", s.sqlPlansTable.Sanitize())
	result, err := s.pool.Exec(ctx, query, cutoff)
	if err != nil {
		return 0, fmt.Errorf("delete SQL plans last referenced before %s: %w", cutoff.Format(time.RFC3339), err)
	}
	return result.RowsAffected(), nil
}

func (s *Sink) deleteExpiredSQLCursorMetadata(ctx context.Context, cutoff time.Time) (int64, error) {
	table := s.sqlCursorMetadataTable.Sanitize()
	query := fmt.Sprintf(`
with expired as materialized (
	select ctid
	from %s
	where last_seen_at < $1
	order by last_seen_at
	limit %d
	for update skip locked
)
delete from %s metadata
using expired
where metadata.ctid = expired.ctid`, table, sqlCursorMetadataDeleteBatchSize, table)

	var deleted int64
	for range sqlCursorMetadataDeleteMaxBatches {
		result, err := s.pool.Exec(ctx, query, cutoff)
		if err != nil {
			return deleted, fmt.Errorf("delete SQL cursor metadata last seen before %s: %w", cutoff.Format(time.RFC3339), err)
		}
		rows := result.RowsAffected()
		deleted += rows
		if rows < sqlCursorMetadataDeleteBatchSize {
			break
		}
	}
	return deleted, nil
}

func (s *Sink) dropExpiredPartitions(ctx context.Context, cutoff time.Time) (int, error) {
	total := 0
	for _, parent := range s.partitionedTables() {
		dropped, err := s.dropExpiredPartitionsForTable(ctx, parent, cutoff)
		if err != nil {
			return total, err
		}
		total += dropped
	}
	return total, nil
}

func (s *Sink) partitionedTables() []pgx.Identifier {
	return []pgx.Identifier{
		s.samplesTable,
		s.sqlSamplesTable,
		s.sessionSamplesTable,
		s.blockingSessionsTable,
		s.databaseActivityTable,
		s.databaseStatusTable,
		s.instanceTable,
		s.resourceLimitTable,
		s.tablespaceTable,
		s.asmDiskgroupTable,
		s.systemCounterTable,
		s.waitClassTable,
		s.systemMetricTable,
		s.dataGuardDestinationTable,
		s.dataGuardLagTable,
		s.dataGuardProcessTable,
		s.scrapeStatusTable,
		s.runtimeSamplesTable,
		s.repositoryIngestTable,
		s.diagnosticEventsTable,
		s.harmIncidentEventsTable,
	}
}

func (s *Sink) dropExpiredPartitionsForTable(ctx context.Context, parent pgx.Identifier, cutoff time.Time) (int, error) {
	const query = `
select child_ns.nspname, child.relname
from pg_inherits
join pg_class parent on parent.oid = pg_inherits.inhparent
join pg_class child on child.oid = pg_inherits.inhrelid
join pg_namespace child_ns on child_ns.oid = child.relnamespace
where parent.oid = to_regclass($1)
`
	rows, err := s.pool.Query(ctx, query, parent.Sanitize())
	if err != nil {
		return 0, fmt.Errorf("list partitions for %s: %w", parent.Sanitize(), err)
	}
	defer rows.Close()

	var expired []pgx.Identifier
	for rows.Next() {
		var schema, partition string
		if err := rows.Scan(&schema, &partition); err != nil {
			return 0, fmt.Errorf("scan partition for %s: %w", parent.Sanitize(), err)
		}
		day, ok := partitionDay(parent, partition)
		if !ok {
			continue
		}
		if !day.AddDate(0, 0, 1).After(cutoff) {
			expired = append(expired, pgx.Identifier{schema, partition})
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("read partitions for %s: %w", parent.Sanitize(), err)
	}

	for _, partition := range expired {
		ddl := fmt.Sprintf("drop table if exists %s", partition.Sanitize())
		if _, err := s.pool.Exec(ctx, ddl); err != nil {
			return 0, fmt.Errorf("drop expired partition %s: %w", partition.Sanitize(), err)
		}
	}
	return len(expired), nil
}

func partitionDay(parent pgx.Identifier, partition string) (time.Time, bool) {
	if len(parent) == 0 {
		return time.Time{}, false
	}
	prefix := parent[len(parent)-1] + "_"
	if !strings.HasPrefix(partition, prefix) {
		return time.Time{}, false
	}
	day, err := time.Parse("2006_01_02", strings.TrimPrefix(partition, prefix))
	if err != nil {
		return time.Time{}, false
	}
	return day, true
}

func (s *Sink) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.flushRuntime(ctx); err != nil {
		s.logger.Warn("Unable to flush PostgreSQL runtime telemetry during shutdown", "error", err)
	}
	if err := s.flushRepositoryIngest(ctx, true); err != nil {
		s.logger.Warn("Unable to flush PostgreSQL repository ingestion accounting during shutdown", "error", err)
	}
	s.pool.Close()
}

func (s *Sink) flushRuntime(ctx context.Context) error {
	samples := s.takePendingRuntime(true)
	if len(samples) == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		s.requeueRuntime(samples)
		return fmt.Errorf("begin runtime telemetry flush: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := ensureDailyPartitions(ctx, tx, s.runtimeSamplesTable,
		collectedTimes(samples, func(v collector.RuntimeSample) time.Time { return v.ObservedAt })); err != nil {
		s.requeueRuntime(samples)
		return fmt.Errorf("ensure runtime telemetry partitions: %w", err)
	}
	if err := s.writeRuntimeSamples(ctx, tx, samples); err != nil {
		s.requeueRuntime(samples)
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		s.requeueRuntime(samples)
		return fmt.Errorf("commit runtime telemetry flush: %w", err)
	}
	return nil
}

func identifier(name, fallback string) pgx.Identifier {
	parts := strings.Split(name, ".")
	out := make(pgx.Identifier, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	if len(out) == 0 {
		return pgx.Identifier{fallback}
	}
	return out
}

func siblingIdentifier(identifier pgx.Identifier, table string) pgx.Identifier {
	if len(identifier) <= 1 {
		return pgx.Identifier{table}
	}
	sibling := append(pgx.Identifier(nil), identifier...)
	sibling[len(sibling)-1] = table
	return sibling
}
