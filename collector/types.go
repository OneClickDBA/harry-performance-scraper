// Copyright (c) 2025, 2026, Oracle and/or its affiliates.

package collector

import (
	"database/sql"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// Scraper collects Oracle DB metrics.
type Scraper struct {
	*MetricsConfiguration
	mu                      *sync.Mutex
	metricsToScrape         map[string]*Metric
	metricDefinitionHashes  map[string][]byte
	scrapeRequests          chan struct{}
	databases               []*Database
	logger                  *slog.Logger
	instanceName            string
	allConstLabels          []string
	planCacheMu             sync.Mutex
	lastSQLDetailCollection map[string]time.Time
	knownPlans              map[string]map[SQLPlanKey]struct{}
	sqlConsumerMu           sync.Mutex
	sqlCounterSnapshots     map[string]map[sqlCounterKey]sqlCounterValues
	sqlConsumerDeltas       map[string]map[string]sqlCounterValues
	activityWatermarkMu     sync.Mutex
	activityWatermarks      map[string]time.Time
	operationalMu           sync.Mutex
	lastOperationalScrape   map[string]time.Time
	sessionCensusMu         sync.Mutex
	lastSessionCensus       map[string]time.Time
	operationalCounters     map[operationalCounterKey]operationalCounterSnapshot
	reconnectDatabase       func(*Database, time.Duration) error
}

type Database struct {
	Name       string
	Up         float64
	Session    *sql.DB
	Config     DatabaseConfig
	connectErr error
	// MetricsCache holds computed metrics for a database, so these metrics are available on each scrape.
	// Given a metric's scrape configuration, it may not be computed on the same interval as other metrics.
	MetricsCache *MetricsCache

	DatabaseLabel string
	startupReady  atomic.Bool
	activityError string
	connection    DatabaseConnectionStatus

	reconnectMU        sync.RWMutex
	reconnectAttemptMU sync.Mutex
	activityMU         sync.RWMutex
}

type DatabaseConnectionState string

const (
	DatabaseConnectionStarting    DatabaseConnectionState = "STARTING"
	DatabaseConnectionActive      DatabaseConnectionState = "ACTIVE"
	DatabaseConnectionQuarantined DatabaseConnectionState = "QUARANTINED"
	DatabaseConnectionProbing     DatabaseConnectionState = "PROBING"
)

type DatabaseConnectionStatus struct {
	State             DatabaseConnectionState
	QueuedAt          *time.Time
	LastFailureAt     *time.Time
	LastFailure       string
	LastProbeAt       *time.Time
	LastProbeDuration *time.Duration
	LastProbeError    string
	ProbeAttempts     int64
	RecoveredAt       *time.Time
}

type MetricsCache struct {
	// The outer map is to be initialized at startup, and when metrics are reloaded.
	// Read access is concurrent, write access is (and must) be from a single thread.
	cache map[*Metric]*MetricCacheRecord
}

// MetricCacheRecord stores metadata associated with a given Metric
type MetricCacheRecord struct {
	// LastScraped is the collector tick time when the metric was last computed.
	LastScraped *time.Time
}

type Config struct {
	ConfigFile string
}

// Metric is an object description
type Metric struct {
	ID               string
	Context          string
	Labels           []string
	MetricsDesc      map[string]string
	MetricsType      map[string]string
	MetricsBuckets   map[string]map[string]string
	FieldToAppend    string
	Request          string
	IgnoreZeroResult bool
	QueryTimeout     string
	ScrapeInterval   string
	Databases        []string
}

// Metrics is a container structure for metrics.
type Metrics struct {
	Metric []*Metric `yaml:"metrics"`
}
