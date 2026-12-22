// Copyright (c) 2021, 2025, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.
// Portions Copyright (c) 2016 Seth Miller <seth@sethmiller.me>

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"html"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	// Required for debugging
	// _ "net/http/pprof"

	"github.com/OneClickDBA/harry-performance-scraper/collector"
	"github.com/OneClickDBA/harry-performance-scraper/ha"
	"github.com/OneClickDBA/harry-performance-scraper/postgresql"
)

// Version will be set at build time.
var Version = "0.0.0.dev"

func parseConfigFile(args []string, getenv func(string) string, output io.Writer) (string, error) {
	flags := flag.NewFlagSet("harry-scraper", flag.ContinueOnError)
	var flagOutput bytes.Buffer
	flags.SetOutput(&flagOutput)
	flags.Usage = func() {
		fmt.Fprintf(flags.Output(), "Usage of harry-scraper:\n")
		fmt.Fprintf(flags.Output(), "  --config.file string\n")
		fmt.Fprintf(flags.Output(), "        File with metrics scraper configuration. (env: CONFIG_FILE)\n")
	}

	configFile := flags.String("config.file", getenv("CONFIG_FILE"), "File with metrics scraper configuration. (env: CONFIG_FILE)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) && output != nil {
			_, _ = output.Write(flagOutput.Bytes())
		}
		return "", err
	}
	if flags.NArg() > 0 {
		return "", fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if strings.TrimSpace(*configFile) == "" {
		return "", errors.New("config file is required; set --config.file or CONFIG_FILE")
	}
	return *configFile, nil
}

func newLogger(levelValue, formatValue string, output io.Writer) (*slog.Logger, error) {
	var level slog.Level
	switch strings.ToLower(levelValue) {
	case "", "info":
		level = slog.LevelInfo
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		return nil, fmt.Errorf("invalid log level %q", levelValue)
	}
	opts := &slog.HandlerOptions{Level: level}
	switch strings.ToLower(formatValue) {
	case "", "logfmt":
		return slog.New(slog.NewTextHandler(output, opts)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(output, opts)), nil
	default:
		return nil, fmt.Errorf("invalid log format %q", formatValue)
	}
}

func landingPageHTML(healthPath string) string {
	escapedVersion := html.EscapeString(Version)
	escapedHealthPath := html.EscapeString(healthPath)
	return "<html><head><title>Harry - Performance Scraper for Oracle Database " + escapedVersion + "</title></head><body><h1>Harry - Performance Scraper for Oracle Database " + escapedVersion + "</h1><p>Writing Oracle metrics to PostgreSQL.</p><p><a href='" + escapedHealthPath + "'>Health</a></p></body></html>"
}

func landingPageHandler(healthPath string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(landingPageHTML(healthPath)))
	}
}

func readinessHandler(ready *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("standby\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	}
}

func listenAddress(addresses *[]string) string {
	if addresses == nil || len(*addresses) == 0 || strings.TrimSpace((*addresses)[0]) == "" {
		return ":9161"
	}
	return (*addresses)[0]
}

func main() {
	var restartRequested atomic.Bool
	code := run(&restartRequested)
	if restartRequested.Load() {
		if err := restartProcess(); err != nil {
			fmt.Fprintf(os.Stderr, "error: unable to restart harry-scraper: %v\n", err)
			os.Exit(1)
		}
	}
	os.Exit(code)
}

// restartProcess replaces the current process image. It only returns on
// failure, and must be called after the scraper has shut down cleanly so that
// buffered telemetry is flushed and PostgreSQL HA leadership is released.
func restartProcess() error {
	executable, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve executable path: %w", err)
	}
	return syscall.Exec(executable, os.Args, os.Environ())
}

// run executes the scraper and reports the process exit code. It sets
// restartRequested when a periodic restart is due; every deferred cleanup step
// has completed by the time it returns.
func run(restartRequested *atomic.Bool) int {
	configFile, err := parseConfigFile(os.Args[1:], os.Getenv, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 2
	}

	bootstrapLogger, _ := newLogger("info", "logfmt", os.Stderr)
	config := &collector.Config{ConfigFile: configFile}
	m, err := collector.LoadMetricsConfiguration(bootstrapLogger, config)
	if err != nil {
		bootstrapLogger.Error("unable to load metrics configuration file", "error", err)
		return 1
	}

	logger, err := newLogger(m.Logging.Level, m.Logging.Format, os.Stderr)
	if err != nil {
		bootstrapLogger.Error("invalid logging configuration", "error", err)
		return 1
	}

	freeOSMemInterval, enableFree := os.LookupEnv("FREE_INTERVAL")
	if enableFree {
		logger.Info("FREE_INTERVAL env var is present, so will attempt to release OS memory", "free_interval", freeOSMemInterval)
	} else {
		logger.Info("FREE_INTERVAL end var is not present, will not periodically attempt to release memory")
	}

	restartInterval, enableRestart := os.LookupEnv("RESTART_INTERVAL")
	if enableRestart {
		logger.Info("RESTART_INTERVAL env var is present, so will restart my own process periodically", "restart_interval", restartInterval)
	} else {
		logger.Info("RESTART_INTERVAL env var is not present, so will not restart myself periodically")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("Starting harry-scraper", "version", Version)
	logger.Info("High availability configuration",
		"enabled", m.HighAvailability.GetEnabled(),
		"scope", m.HighAvailability.GetScope(),
		"retry_interval", m.HighAvailability.GetRetryInterval(),
		"validation_interval", m.HighAvailability.GetValidationInterval())
	logger.Info("SQL execution plan collection configuration",
		"enabled", m.Performance.SQLPlans.GetEnabled(),
		"interval", m.Performance.SQLPlans.GetInterval(),
		"top_n", m.Performance.SQLPlans.GetTopN(),
		"query_timeout", m.Performance.SQLPlans.GetQueryTimeout())
	logger.Info("Database activity collection configuration",
		"source", m.Performance.Activity.GetSource(),
		"interval", m.Performance.Activity.GetInterval(),
		"query_timeout", m.Performance.Activity.GetQueryTimeout())
	logger.Info("Session census collection configuration",
		"enabled", m.Performance.Sessions.GetEnabled(),
		"interval", m.Performance.Sessions.GetInterval())
	logger.Info("Operational collection configuration",
		"enabled", m.Operational.GetEnabled(),
		"interval", m.Operational.GetInterval(),
		"query_timeout", m.Operational.GetQueryTimeout())
	logger.Info("Dead connection detection configuration",
		"enabled", m.Metrics.DeadConnectionDetection.GetEnabled(),
		"interval", m.Metrics.DeadConnectionDetection.GetInterval(),
		"probe_timeout", m.Metrics.DeadConnectionDetection.GetProbeTimeout())
	logger.Info("HARM diagnostic alert collection configuration",
		"enabled", m.HARM.GetEnabled(),
		"interval", m.HARM.GetInterval(),
		"query_timeout", m.HARM.GetQueryTimeout(),
		"initial_lookback", m.HARM.GetInitialLookback(),
		"overlap", m.HARM.GetOverlap(),
		"resolved_retention", m.HARM.GetResolvedRetention())
	if m.Performance.Activity.GetSource() == "ash" {
		logger.Warn("Oracle ASH collection is enabled; the operator is responsible for verifying Oracle Diagnostics Pack licensing")
	}

	var ready atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", readinessHandler(&ready))
	mux.HandleFunc("/", landingPageHandler("/healthz"))

	server := &http.Server{
		Addr:              listenAddress(m.Web.ListenAddresses),
		ReadHeaderTimeout: m.Web.GetReadHeaderTimeout(),
		ReadTimeout:       m.Web.GetReadTimeout(),
		IdleTimeout:       m.Web.GetIdleTimeout(),
		Handler:           mux,
	}
	serverErr := make(chan error, 1)
	go func() {
		logger.Info("Starting health server", "address", server.Addr)
		serverErr <- server.ListenAndServe()
	}()
	shutdownServer := func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("HTTP server shutdown error", "error", err)
		}
	}

	var elector *ha.Elector
	if m.HighAvailability.GetEnabled() {
		elector, err = ha.New(logger, m.Output.PostgreSQL.URL, m.HighAvailability.GetScope(),
			m.HighAvailability.GetRetryInterval(), m.HighAvailability.GetValidationInterval())
		if err != nil {
			logger.Error("unable to initialize PostgreSQL HA election", "error", err)
			shutdownServer()
			return 1
		}
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := elector.Close(closeCtx); err != nil {
				logger.Warn("Unable to close PostgreSQL HA leadership connection", "error", err)
			}
		}()
		acquireErr := make(chan error, 1)
		go func() { acquireErr <- elector.Acquire(ctx) }()
		select {
		case err := <-acquireErr:
			if err != nil {
				if errors.Is(err, context.Canceled) && ctx.Err() != nil {
					logger.Info("Shutting down while waiting for PostgreSQL HA leadership")
					shutdownServer()
					return 0
				}
				logger.Error("PostgreSQL HA election failed", "error", err)
				shutdownServer()
				return 1
			}
		case err := <-serverErr:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("Listening error", "error", err)
			}
			return 1
		case <-ctx.Done():
			logger.Info("Shutting down while waiting for PostgreSQL HA leadership")
			shutdownServer()
			return 0
		}
	} else {
		logger.Warn("PostgreSQL HA leadership is disabled; this instance will scrape immediately")
	}

	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()
	var leadershipErr <-chan error
	if elector != nil {
		monitorErr := make(chan error, 1)
		leadershipErr = monitorErr
		go func() { monitorErr <- elector.Monitor(workCtx) }()
	}
	scraper := collector.NewScraper(logger, m)
	sink, err := postgresql.New(workCtx, logger, m.Output.PostgreSQL, m.HARM.GetResolvedRetention())
	if err != nil {
		logger.Error("unable to initialize PostgreSQL output", "error", err)
		shutdownServer()
		return 1
	}
	defer sink.Close()
	select {
	case err := <-leadershipErr:
		cancelWork()
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			logger.Info("Shutting down during startup")
			shutdownServer()
			return 0
		}
		logger.Error("PostgreSQL HA leadership lost during startup", "error", err)
		shutdownServer()
		return 1
	default:
	}

	logger.Info("Writing metrics to PostgreSQL",
		"samples_table", m.Output.PostgreSQL.SamplesTable,
		"sql_samples_table", m.Output.PostgreSQL.SQLSamplesTable,
		"session_samples_table", m.Output.PostgreSQL.SessionSamplesTable,
		"blocking_sessions_table", m.Output.PostgreSQL.BlockingSessionsTable,
		"database_activity_table", m.Output.PostgreSQL.DatabaseActivityTable)

	// Arm the periodic rebirth timer. A nil channel blocks forever in the
	// shutdown select below, so a disabled or invalid interval needs no guard.
	var restartAfter <-chan time.Time
	if enableRestart {
		duration, err := time.ParseDuration(restartInterval)
		if err != nil {
			logger.Info("Could not parse RESTART_INTERVAL, so ignoring it")
		} else if duration <= 0 {
			logger.Info("RESTART_INTERVAL must be greater than zero, so ignoring it")
		} else {
			restartTimer := time.NewTimer(duration)
			defer restartTimer.Stop()
			restartAfter = restartTimer.C
		}
	}

	// start a ticker to free OS memory
	if enableFree {
		duration, err := time.ParseDuration(freeOSMemInterval)
		if err != nil {
			logger.Info("Could not parse FREE_INTERVAL, so ignoring it")
		} else if duration <= 0 {
			logger.Info("FREE_INTERVAL must be greater than zero, so ignoring it")
		} else {
			memTicker := time.NewTicker(duration)
			defer memTicker.Stop()

			go func() {
				for {
					<-memTicker.C
					logger.Info("attempting to free OS memory")
					debug.FreeOSMemory()
				}
			}()
		}

	}

	go scraper.InitializeDatabases()
	go scraper.RunScheduledScrapes(workCtx, sink)
	go scraper.RunActivitySampling(workCtx, sink)
	go scraper.RunDeadConnectionDetection(workCtx, sink)
	go scraper.RunHARMCollection(workCtx, sink)
	ready.Store(true)

	select {
	case <-ctx.Done():
		ready.Store(false)
		cancelWork()
		logger.Info("Shutting down")
		shutdownServer()
		return 0
	case <-restartAfter:
		ready.Store(false)
		cancelWork()
		logger.Info("Restart interval elapsed; shutting down before restarting the process",
			"restart_interval", restartInterval)
		shutdownServer()
		restartRequested.Store(true)
		return 0
	case err := <-leadershipErr:
		ready.Store(false)
		cancelWork()
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			logger.Info("Shutting down")
			shutdownServer()
			return 0
		}
		logger.Error("PostgreSQL HA leadership lost; shutting down", "error", err)
		shutdownServer()
		return 1
	case err := <-serverErr:
		ready.Store(false)
		cancelWork()
		if errors.Is(err, http.ErrServerClosed) {
			return 0
		}
		logger.Error("Listening error", "error", err)
		return 1
	}
}
