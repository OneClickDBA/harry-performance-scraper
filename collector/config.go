// Copyright (c) 2025, 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/OneClickDBA/harry-performance-scraper/azvault"
	"github.com/OneClickDBA/harry-performance-scraper/hashivault"
	"github.com/OneClickDBA/harry-performance-scraper/ocivault"
	"go.yaml.in/yaml/v2"
)

var (
	getOCIVaultSecret       = ocivault.GetVaultSecret
	getAZVaultSecret        = azvault.GetVaultSecret
	getHashiCorpVaultSecret = func(logger *slog.Logger, cfg *HashiCorpVault, requiredKeys []string) (map[string]string, error) {
		client, err := hashivault.CreateVaultClient(logger, cfg.Socket)
		if err != nil {
			return nil, err
		}
		return client.GetVaultSecret(cfg.MountType, cfg.MountName, cfg.SecretPath, requiredKeys)
	}
)

type MetricsConfiguration struct {
	ListenAddress    string                    `yaml:"listenAddress"`
	Databases        map[string]DatabaseConfig `yaml:"databases"`
	Metrics          MetricsConfig             `yaml:"metrics"`
	Operational      OperationalConfig         `yaml:"operational"`
	Performance      PerformanceConfig         `yaml:"performance"`
	HARM             HARMConfig                `yaml:"harm"`
	HighAvailability HighAvailabilityConfig    `yaml:"highAvailability"`
	Output           OutputConfig              `yaml:"output"`
	Logging          LoggingConfig             `yaml:"log"`
	Web              WebConfig                 `yaml:"web"`
}

type HighAvailabilityConfig struct {
	Enabled            *bool          `yaml:"enabled"`
	Scope              string         `yaml:"scope"`
	RetryInterval      *time.Duration `yaml:"retryInterval"`
	ValidationInterval *time.Duration `yaml:"validationInterval"`
}

func (c HighAvailabilityConfig) GetEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

func (c HighAvailabilityConfig) GetScope() string {
	if c.Scope == "" {
		return "default"
	}
	return c.Scope
}

func (c HighAvailabilityConfig) GetRetryInterval() time.Duration {
	if c.RetryInterval == nil {
		return 5 * time.Second
	}
	return *c.RetryInterval
}

func (c HighAvailabilityConfig) GetValidationInterval() time.Duration {
	if c.ValidationInterval == nil {
		return 2 * time.Second
	}
	return *c.ValidationInterval
}

type WebConfig struct {
	ListenAddresses   *[]string      `yaml:"listenAddresses"`
	ReadHeaderTimeout *time.Duration `yaml:"readHeaderTimeout"`
	ReadTimeout       *time.Duration `yaml:"readTimeout"`
	IdleTimeout       *time.Duration `yaml:"idleTimeout"`
}

type DatabaseConfig struct {
	Username      string
	Password      string
	PasswordFile  string `yaml:"passwordFile"`
	URL           string `yaml:"url"`
	ConnectConfig `yaml:",inline"`
	Vault         *VaultConfig      `yaml:"vault,omitempty"`
	Labels        map[string]string `yaml:"labels,omitempty"`
}

type ConnectConfig struct {
	Role               string
	TNSAdmin           string         `yaml:"tnsAdmin"`
	ExternalAuth       bool           `yaml:"externalAuth"`
	ConnMaxLifetime    *time.Duration `yaml:"connMaxLifetime"`
	ConnMaxIdleTime    *time.Duration `yaml:"connMaxIdleTime"`
	MaxOpenConns       *int           `yaml:"maxOpenConns"`
	MaxIdleConns       *int           `yaml:"maxIdleConns"`
	PoolIncrement      *int           `yaml:"poolIncrement"`
	PoolMaxConnections *int           `yaml:"poolMaxConnections"`
	PoolMinConnections *int           `yaml:"poolMinConnections"`
	QueryTimeout       *int           `yaml:"queryTimeout"`
}

type VaultConfig struct {
	// OCI if present, OCI vault will be used to load username and/or password.
	OCI *OCIVault `yaml:"oci"`
	// Azure if present, Azure vault will be used to load username and/or password.
	Azure *AZVault `yaml:"azure"`
	// HashiCorp Vault if present. HashiCorp Vault will be used to fetch database credentials.
	HashiCorp *HashiCorpVault `yaml:"hashicorp"`
}

type OCIVault struct {
	ID             string            `yaml:"id"`
	Auth           ocivault.AuthMode `yaml:"auth,omitempty"`
	UsernameSecret string            `yaml:"usernameSecret"`
	PasswordSecret string            `yaml:"passwordSecret"`
}

type AZVault struct {
	ID             string `yaml:"id"`
	UsernameSecret string `yaml:"usernameSecret"`
	PasswordSecret string `yaml:"passwordSecret"`
}

type HashiCorpVault struct {
	Socket       string `yaml:"proxySocket"`
	MountType    string `yaml:"mountType"`
	MountName    string `yaml:"mountName"`
	SecretPath   string `yaml:"secretPath"`
	UsernameAttr string `yaml:"usernameAttribute"`
	PasswordAttr string `yaml:"passwordAttribute"`
	AsProxy      string `yaml:"useAsProxyFor"`
	// Private to avoid making multiple calls
	fetchedSecert map[string]string
}

type MetricsConfig struct {
	DatabaseLabel           string                        `yaml:"databaseLabel"`
	Definitions             []string                      `yaml:"definitions"`
	ScrapeInterval          *time.Duration                `yaml:"scrapeInterval"`
	DeadConnectionDetection DeadConnectionDetectionConfig `yaml:"deadConnectionDetection"`
}

type DeadConnectionDetectionConfig struct {
	Enabled      *bool          `yaml:"enabled"`
	Interval     *time.Duration `yaml:"interval"`
	ProbeTimeout *time.Duration `yaml:"probeTimeout"`
}

func (c DeadConnectionDetectionConfig) GetEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

func (c DeadConnectionDetectionConfig) GetInterval() time.Duration {
	if c.Interval == nil {
		return 5 * time.Minute
	}
	return *c.Interval
}

func (c DeadConnectionDetectionConfig) GetProbeTimeout() time.Duration {
	if c.ProbeTimeout == nil {
		return 5 * time.Second
	}
	return *c.ProbeTimeout
}

type PerformanceConfig struct {
	Activity ActivityConfig `yaml:"activity"`
	Sessions SessionConfig  `yaml:"sessions"`
	SQLPlans SQLPlanConfig  `yaml:"sqlPlans"`
}

// SessionConfig controls the full GV$SESSION census. The census records every
// connected user session, including idle ones, so it is demographic data
// rather than performance data: it answers who is connected, from where, and
// since when. Waiting sessions are collected separately and far more often by
// the activity sampler, and per-instance session counts are collected by the
// operational collector, so the census does not need the scrape interval.
type SessionConfig struct {
	Enabled  *bool          `yaml:"enabled"`
	Interval *time.Duration `yaml:"interval"`
}

func (c SessionConfig) GetEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

func (c SessionConfig) GetInterval() time.Duration {
	if c.Interval == nil {
		return time.Minute
	}
	return *c.Interval
}

type OperationalConfig struct {
	Enabled      *bool          `yaml:"enabled"`
	Interval     *time.Duration `yaml:"interval"`
	QueryTimeout *time.Duration `yaml:"queryTimeout"`
}

// HARMConfig controls collection of persistent Oracle diagnostic incidents.
// It is disabled by default because V$DIAG_ALERT_EXT requires an additional
// Oracle privilege in least-privilege deployments.
type HARMConfig struct {
	Enabled         *bool          `yaml:"enabled"`
	Interval        *time.Duration `yaml:"interval"`
	QueryTimeout    *time.Duration `yaml:"queryTimeout"`
	InitialLookback *time.Duration `yaml:"initialLookback"`
	Overlap         *time.Duration `yaml:"overlap"`
	// ResolvedRetention optionally deletes resolved incidents once their raw
	// evidence has already expired. Zero, the default, keeps them forever:
	// an incident carries who resolved it and when, which is audit evidence in
	// its own right, and the rows are small enough that growth is not a
	// practical concern.
	ResolvedRetention *time.Duration `yaml:"resolvedRetention"`
}

// GetResolvedRetention returns how long a resolved incident is kept after it
// was resolved. Zero disables deletion entirely.
func (c HARMConfig) GetResolvedRetention() time.Duration {
	if c.ResolvedRetention == nil {
		return 0
	}
	return *c.ResolvedRetention
}

func (c HARMConfig) GetEnabled() bool {
	return c.Enabled != nil && *c.Enabled
}

func (c HARMConfig) GetInterval() time.Duration {
	if c.Interval == nil {
		return 2 * time.Minute
	}
	return *c.Interval
}

func (c HARMConfig) GetQueryTimeout() time.Duration {
	if c.QueryTimeout == nil {
		return 10 * time.Second
	}
	return *c.QueryTimeout
}

func (c HARMConfig) GetInitialLookback() time.Duration {
	if c.InitialLookback == nil {
		return 15 * time.Minute
	}
	return *c.InitialLookback
}

func (c HARMConfig) GetOverlap() time.Duration {
	if c.Overlap == nil {
		return 5 * time.Minute
	}
	return *c.Overlap
}

func (c OperationalConfig) GetEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

func (c OperationalConfig) GetInterval() time.Duration {
	if c.Interval == nil {
		return time.Minute
	}
	return *c.Interval
}

func (c OperationalConfig) GetQueryTimeout() time.Duration {
	if c.QueryTimeout == nil {
		return 10 * time.Second
	}
	return *c.QueryTimeout
}

type ActivityConfig struct {
	Source       string         `yaml:"source"`
	Interval     *time.Duration `yaml:"interval"`
	QueryTimeout *time.Duration `yaml:"queryTimeout"`
}

func (c ActivityConfig) GetSource() string {
	if strings.TrimSpace(c.Source) == "" {
		return "session"
	}
	return strings.ToLower(c.Source)
}

func (c ActivityConfig) GetInterval() time.Duration {
	if c.Interval == nil {
		return 2 * time.Second
	}
	return *c.Interval
}

func (c ActivityConfig) GetQueryTimeout() time.Duration {
	if c.QueryTimeout == nil {
		return 2 * time.Second
	}
	return *c.QueryTimeout
}

type SQLPlanConfig struct {
	Enabled      *bool          `yaml:"enabled"`
	Interval     *time.Duration `yaml:"interval"`
	TopN         *int           `yaml:"topN"`
	QueryTimeout *time.Duration `yaml:"queryTimeout"`
}

func (c SQLPlanConfig) GetEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

func (c SQLPlanConfig) GetInterval() time.Duration {
	if c.Interval == nil {
		return 2 * time.Minute
	}
	return *c.Interval
}

func (c SQLPlanConfig) GetTopN() int {
	if c.TopN == nil {
		return 20
	}
	return *c.TopN
}

func (c SQLPlanConfig) GetQueryTimeout() time.Duration {
	if c.QueryTimeout == nil {
		return 10 * time.Second
	}
	return *c.QueryTimeout
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type OutputConfig struct {
	PostgreSQL PostgreSQLConfig `yaml:"postgresql"`
}

type PostgreSQLConfig struct {
	URL string `yaml:"url"`
	// GrafanaRole is an existing least-privilege PostgreSQL role that reads the
	// repository and runs the HARM action functions. When set, Harry reapplies
	// its grants on every migration, so a role never silently loses access to a
	// table or function added by a later release.
	GrafanaRole           string         `yaml:"grafanaRole"`
	MaxConns              *int32         `yaml:"maxConns"`
	MinConns              *int32         `yaml:"minConns"`
	ConnMaxLifetime       *time.Duration `yaml:"connMaxLifetime"`
	Retention             *time.Duration `yaml:"retention"`
	AutoMigrate           *bool          `yaml:"autoMigrate"`
	SamplesTable          string         `yaml:"samplesTable"`
	SQLSamplesTable       string         `yaml:"sqlSamplesTable"`
	SessionSamplesTable   string         `yaml:"sessionSamplesTable"`
	BlockingSessionsTable string         `yaml:"blockingSessionsTable"`
	DatabaseActivityTable string         `yaml:"databaseActivityTable"`
}

func (p PostgreSQLConfig) GetMaxConns() int32 {
	if p.MaxConns == nil {
		return 4
	}
	return *p.MaxConns
}

func (p PostgreSQLConfig) GetMinConns() int32 {
	if p.MinConns == nil {
		return 0
	}
	return *p.MinConns
}

func (p PostgreSQLConfig) GetConnMaxLifetime() time.Duration {
	if p.ConnMaxLifetime == nil {
		return time.Hour
	}
	return *p.ConnMaxLifetime
}

func (p PostgreSQLConfig) GetRetention() time.Duration {
	if p.Retention == nil {
		return 0
	}
	return *p.Retention
}

// GetGrafanaRole returns the configured reader role, trimmed. An empty value
// disables grant management entirely.
func (p PostgreSQLConfig) GetGrafanaRole() string {
	return strings.TrimSpace(p.GrafanaRole)
}

func (p PostgreSQLConfig) GetAutoMigrate() bool {
	if p.AutoMigrate == nil {
		return true
	}
	return *p.AutoMigrate
}

func (m *MetricsConfiguration) DatabaseLabel() string {
	if len(m.Metrics.DatabaseLabel) == 0 {
		return "database"
	}
	return m.Metrics.DatabaseLabel
}

func (m *MetricsConfiguration) ScrapeInterval() time.Duration {
	return *m.Metrics.ScrapeInterval
}

func (wc WebConfig) GetReadHeaderTimeout() time.Duration {
	if wc.ReadHeaderTimeout == nil {
		return 10 * time.Second
	}
	return *wc.ReadHeaderTimeout
}

func (wc WebConfig) GetReadTimeout() time.Duration {
	if wc.ReadTimeout == nil {
		return 30 * time.Second
	}
	return *wc.ReadTimeout
}

func (wc WebConfig) GetIdleTimeout() time.Duration {
	if wc.IdleTimeout == nil {
		return 120 * time.Second
	}
	return *wc.IdleTimeout
}

func (m *MetricsConfiguration) MetricDefinitionFiles() []string {
	return m.Metrics.Definitions
}

func (c ConnectConfig) GetMaxOpenConns() int {
	if c.MaxOpenConns == nil {
		return 10
	}
	return *c.MaxOpenConns
}

func (c ConnectConfig) GetMaxIdleConns() int {
	if c.MaxIdleConns == nil {
		return 10
	}
	return *c.MaxIdleConns
}

func (c ConnectConfig) GetConnMaxLifetime() time.Duration {
	if c.ConnMaxLifetime == nil {
		return 30 * time.Minute
	}
	return *c.ConnMaxLifetime
}

func (c ConnectConfig) GetConnMaxIdleTime() time.Duration {
	if c.ConnMaxIdleTime == nil {
		return 5 * time.Minute
	}
	return *c.ConnMaxIdleTime
}

func (c ConnectConfig) GetPoolMaxConnections() int {
	if c.PoolMaxConnections == nil {
		return -1
	}
	return *c.PoolMaxConnections
}

func (c ConnectConfig) GetPoolMinConnections() int {
	if c.PoolMinConnections == nil {
		return -1
	}
	return *c.PoolMinConnections
}

func (c ConnectConfig) GetPoolIncrement() int {
	if c.PoolIncrement == nil {
		return -1
	}
	return *c.PoolIncrement
}

func (c ConnectConfig) GetQueryTimeout() int {
	if c.QueryTimeout == nil {
		return 5
	}
	return *c.QueryTimeout
}

func (h HashiCorpVault) GetUsernameAttr() string {
	if h.UsernameAttr == "" || h.MountType == hashivault.MountTypeDatabase {
		return "username"
	}
	return h.UsernameAttr
}

func (h HashiCorpVault) GetPasswordAttr() string {
	if h.PasswordAttr == "" || h.MountType == hashivault.MountTypeDatabase {
		return "password"
	}
	return h.PasswordAttr
}

func (d DatabaseConfig) fetchHashiCorpVaultSecret() error {
	if len(d.Vault.HashiCorp.fetchedSecert) > 0 {
		// Secret is already fetched, do nothing
		return nil
	}
	// Set default username and password attribute values
	requiredKeys := []string{d.Vault.HashiCorp.GetUsernameAttr(), d.Vault.HashiCorp.GetPasswordAttr()}
	secret, err := getHashiCorpVaultSecret(slog.Default(), d.Vault.HashiCorp, requiredKeys)
	if err != nil {
		return err
	}
	d.Vault.HashiCorp.fetchedSecert = secret
	return nil
}

func (d DatabaseConfig) GetUsername() (string, error) {
	if d.isOCIVault() && d.Vault.OCI.UsernameSecret != "" {
		return getOCIVaultSecret(d.Vault.OCI.ID, d.Vault.OCI.UsernameSecret, d.Vault.OCI.Auth)
	}
	if d.isAzureVault() && d.Vault.Azure.UsernameSecret != "" {
		return getAZVaultSecret(d.Vault.Azure.ID, d.Vault.Azure.UsernameSecret)
	}
	if d.isHashiCorpVault() && d.Vault.HashiCorp.MountType != "" && d.Vault.HashiCorp.MountName != "" && d.Vault.HashiCorp.SecretPath != "" {
		if err := d.fetchHashiCorpVaultSecret(); err != nil {
			return "", err
		}
		userName := d.Vault.HashiCorp.fetchedSecert[d.Vault.HashiCorp.GetUsernameAttr()]
		if d.Vault.HashiCorp.AsProxy == "" {
			return userName, nil
		} else {
			return fmt.Sprintf("%s[%s]", userName, d.Vault.HashiCorp.AsProxy), nil
		}
	}
	return d.Username, nil
}

func (d DatabaseConfig) GetPassword() (string, error) {
	if d.PasswordFile != "" {
		bytes, err := os.ReadFile(d.PasswordFile)
		if err != nil {
			return "", fmt.Errorf("failed to read password file %q: %w", d.PasswordFile, err)
		}
		return string(bytes), nil
	}
	if d.isOCIVault() && d.Vault.OCI.PasswordSecret != "" {
		return getOCIVaultSecret(d.Vault.OCI.ID, d.Vault.OCI.PasswordSecret, d.Vault.OCI.Auth)
	}
	if d.isAzureVault() && d.Vault.Azure.PasswordSecret != "" {
		return getAZVaultSecret(d.Vault.Azure.ID, d.Vault.Azure.PasswordSecret)
	}
	if d.isHashiCorpVault() && d.Vault.HashiCorp.MountType != "" && d.Vault.HashiCorp.MountName != "" && d.Vault.HashiCorp.SecretPath != "" {
		if err := d.fetchHashiCorpVaultSecret(); err != nil {
			return "", err
		}
		return d.Vault.HashiCorp.fetchedSecert[d.Vault.HashiCorp.GetPasswordAttr()], nil
	}
	return d.Password, nil
}

func (d DatabaseConfig) isOCIVault() bool {
	return d.Vault != nil && d.Vault.OCI != nil
}

func (d DatabaseConfig) isAzureVault() bool {
	return d.Vault != nil && d.Vault.Azure != nil
}

func (d DatabaseConfig) isHashiCorpVault() bool {
	return d.Vault != nil && d.Vault.HashiCorp != nil
}

func LoadMetricsConfiguration(logger *slog.Logger, cfg *Config) (*MetricsConfiguration, error) {
	m := &MetricsConfiguration{}
	if cfg == nil {
		return m, fmt.Errorf("config file is required")
	}
	if len(strings.TrimSpace(cfg.ConfigFile)) == 0 {
		return m, fmt.Errorf("config file is required")
	}

	content, err := os.ReadFile(cfg.ConfigFile)
	if err != nil {
		return m, err
	}
	expanded := os.Expand(string(content), func(s string) string {
		// allows escaping literal $ characters
		if s == "$" {
			return "$"
		}
		return os.Getenv(s)
	})
	if yerr := yaml.UnmarshalStrict([]byte(expanded), m); yerr != nil {
		return m, yerr
	}

	m.merge()
	return m, m.validate(logger)
}

func (m *MetricsConfiguration) merge() {
	m.mergeWebConfig()
	m.mergeLoggingConfig()
	m.mergeOutputConfig()
	if m.Metrics.ScrapeInterval == nil {
		scrapeInterval := time.Duration(0)
		m.Metrics.ScrapeInterval = &scrapeInterval
	}
}

func (m *MetricsConfiguration) mergeWebConfig() {
	if m.Web.ListenAddresses == nil {
		listenAddresses := []string{":9161"}
		m.Web.ListenAddresses = &listenAddresses
	}
}

func (m *MetricsConfiguration) mergeLoggingConfig() {
	if len(m.Logging.Level) == 0 {
		m.Logging.Level = "info"
	}
	if len(m.Logging.Format) == 0 {
		m.Logging.Format = "logfmt"
	}
}

func (m *MetricsConfiguration) mergeOutputConfig() {
	if len(m.Output.PostgreSQL.SamplesTable) == 0 {
		m.Output.PostgreSQL.SamplesTable = "oracle_metric_samples"
	}
	if len(m.Output.PostgreSQL.SQLSamplesTable) == 0 {
		m.Output.PostgreSQL.SQLSamplesTable = "oracle_sql_samples"
	}
	if len(m.Output.PostgreSQL.SessionSamplesTable) == 0 {
		m.Output.PostgreSQL.SessionSamplesTable = "oracle_session_samples"
	}
	if len(m.Output.PostgreSQL.BlockingSessionsTable) == 0 {
		m.Output.PostgreSQL.BlockingSessionsTable = "oracle_blocking_session_samples"
	}
	if len(m.Output.PostgreSQL.DatabaseActivityTable) == 0 {
		m.Output.PostgreSQL.DatabaseActivityTable = "oracle_database_activity_samples"
	}
}

func (m *MetricsConfiguration) validate(logger *slog.Logger) error {
	m.checkDuplicatedDatabases(logger)
	if err := m.validateHighAvailabilityConfig(); err != nil {
		return err
	}
	if err := m.validateOCIVaultAuth(); err != nil {
		return err
	}
	if err := m.validateLoggingConfig(); err != nil {
		return err
	}
	if err := m.validateOperationalConfig(); err != nil {
		return err
	}
	if err := m.validatePerformanceConfig(); err != nil {
		return err
	}
	if err := m.validateHARMConfig(); err != nil {
		return err
	}
	if err := m.validateDeadConnectionDetectionConfig(); err != nil {
		return err
	}
	return nil
}

func (m *MetricsConfiguration) validateHARMConfig() error {
	if !m.HARM.GetEnabled() {
		return nil
	}
	if m.HARM.GetInterval() <= 0 {
		return fmt.Errorf("harm.interval must be greater than zero")
	}
	if m.HARM.GetQueryTimeout() <= 0 {
		return fmt.Errorf("harm.queryTimeout must be greater than zero")
	}
	if m.HARM.GetInitialLookback() <= 0 {
		return fmt.Errorf("harm.initialLookback must be greater than zero")
	}
	if m.HARM.GetOverlap() < 0 {
		return fmt.Errorf("harm.overlap must not be negative")
	}
	if m.HARM.GetResolvedRetention() < 0 {
		return fmt.Errorf("harm.resolvedRetention must not be negative")
	}
	return nil
}

func (m *MetricsConfiguration) validateDeadConnectionDetectionConfig() error {
	if !m.Metrics.DeadConnectionDetection.GetEnabled() {
		return nil
	}
	if m.Metrics.DeadConnectionDetection.GetInterval() <= 0 {
		return fmt.Errorf("metrics.deadConnectionDetection.interval must be greater than zero")
	}
	if m.Metrics.DeadConnectionDetection.GetProbeTimeout() <= 0 {
		return fmt.Errorf("metrics.deadConnectionDetection.probeTimeout must be greater than zero")
	}
	return nil
}

func (m *MetricsConfiguration) validateHighAvailabilityConfig() error {
	if !m.HighAvailability.GetEnabled() {
		return nil
	}
	scope := m.HighAvailability.GetScope()
	if len(scope) > 63 {
		return fmt.Errorf("highAvailability.scope must not exceed 63 characters")
	}
	for i, r := range scope {
		alphaNumeric := r >= 'a' && r <= 'z' || r >= '0' && r <= '9'
		valid := alphaNumeric || i > 0 && (r == '.' || r == '_' || r == '-')
		if !valid {
			return fmt.Errorf("highAvailability.scope must match [a-z0-9][a-z0-9._-]{0,62}")
		}
	}
	if m.HighAvailability.GetRetryInterval() <= 0 {
		return fmt.Errorf("highAvailability.retryInterval must be greater than zero")
	}
	if m.HighAvailability.GetValidationInterval() <= 0 {
		return fmt.Errorf("highAvailability.validationInterval must be greater than zero")
	}
	return nil
}

func (m *MetricsConfiguration) validateOperationalConfig() error {
	if !m.Operational.GetEnabled() {
		return nil
	}
	if m.Operational.GetInterval() <= 0 {
		return fmt.Errorf("operational.interval must be greater than zero")
	}
	if m.Operational.GetQueryTimeout() <= 0 {
		return fmt.Errorf("operational.queryTimeout must be greater than zero")
	}
	return nil
}

func (m *MetricsConfiguration) validatePerformanceConfig() error {
	switch m.Performance.Activity.GetSource() {
	case "session", "ash":
	default:
		return fmt.Errorf("performance.activity.source must be session or ash")
	}
	if m.Performance.Activity.GetInterval() <= 0 {
		return fmt.Errorf("performance.activity.interval must be greater than zero")
	}
	if m.Performance.Activity.GetQueryTimeout() <= 0 {
		return fmt.Errorf("performance.activity.queryTimeout must be greater than zero")
	}
	if m.Performance.Sessions.GetEnabled() && m.Performance.Sessions.GetInterval() <= 0 {
		return fmt.Errorf("performance.sessions.interval must be greater than zero")
	}
	if !m.Performance.SQLPlans.GetEnabled() {
		return nil
	}
	if m.Performance.SQLPlans.GetInterval() <= 0 {
		return fmt.Errorf("performance.sqlPlans.interval must be greater than zero")
	}
	if m.Performance.SQLPlans.GetTopN() <= 0 || m.Performance.SQLPlans.GetTopN() > topSQLLimit {
		return fmt.Errorf("performance.sqlPlans.topN must be between 1 and %d", topSQLLimit)
	}
	if m.Performance.SQLPlans.GetQueryTimeout() <= 0 {
		return fmt.Errorf("performance.sqlPlans.queryTimeout must be greater than zero")
	}
	return nil
}

func (m *MetricsConfiguration) validateOCIVaultAuth() error {
	for name, cfg := range m.Databases {
		if cfg.Vault == nil || cfg.Vault.OCI == nil {
			continue
		}
		if err := ocivault.ValidateAuthMode(cfg.Vault.OCI.Auth); err != nil {
			return fmt.Errorf("database %q: %w", name, err)
		}
	}
	return nil
}

func (m *MetricsConfiguration) validateLoggingConfig() error {
	switch m.Logging.Level {
	case "", "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("invalid log.level %q; accepted values are debug, info, warn, error", m.Logging.Level)
	}
	switch m.Logging.Format {
	case "", "logfmt", "json":
	default:
		return fmt.Errorf("invalid log.format %q; accepted values are logfmt, json", m.Logging.Format)
	}
	return nil
}

// checkDuplicatedDatabases validates duplicated databases. If a database entry is duplicated, log a warning.
func (m *MetricsConfiguration) checkDuplicatedDatabases(logger *slog.Logger) {
	type dbkey struct {
		URL      string
		Username string
	}

	dbs := map[dbkey][]string{}
	for db, cfg := range m.Databases {
		key := dbkey{
			URL:      cfg.URL,
			Username: strings.ToLower(cfg.Username),
		}
		dbs[key] = append(dbs[key], db)
	}

	for _, v := range dbs {
		if len(v) > 1 {
			logger.Warn("duplicated database connections", "database connections", strings.Join(v, ", "), "count", len(v))
		}
	}
}
