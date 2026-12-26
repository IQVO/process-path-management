// Command pathmgmt-seed converges a RUNNING process-path-management to the
// declared catalogue (catalogue/paths.json, embedded through the root
// catalogue package) over the service's own REST API, with the semantics of
// scripts/seed_catalogue.py (ADR 0044). The Helm chart runs it as a
// post-install, post-upgrade hook Job (catalogueSeed.enabled), so a rebuilt
// cluster defines its paths with the deployment instead of waiting for an
// operator; the script stays the manual path.
//
// SEED_BASE_URL is mandatory (no localhost default: the chart sets it to the
// in-cluster Service). It waits for GET /readyz for a bounded 120 s, then
// converges every declared entry and exits 0 only when all of them are.
// Only the telemetry adapter is wired from internal/**; the one dependency it
// calls is the service itself (ADR 0048).
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/claudioed/process-path-management/internal/application/errdesc"

	"github.com/claudioed/process-path-management/catalogue"
	"github.com/claudioed/process-path-management/internal/adapters/outbound/telemetry"
)

// errMissingBaseURL is returned when SEED_BASE_URL is unset.
var errMissingBaseURL = errors.New("SEED_BASE_URL is required: the base URL of this release's own process-path-management Service, e.g. http://process-path-management:80")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		slog.Error("pathmgmt-seed exited with error", "error", errdesc.Safe(err))
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	logger := newLogger(getenv("LOG_LEVEL", "info"))
	slog.SetDefault(logger)

	baseURL := os.Getenv("SEED_BASE_URL")
	if strings.TrimSpace(baseURL) == "" {
		return errMissingBaseURL
	}
	client, err := newAPI(baseURL)
	if err != nil {
		return err
	}
	flush, err := setupTelemetry(ctx)
	if err != nil {
		return err
	}
	defer flush()
	return tracedSeed(ctx, client, catalogue.Paths(), seedWaitBudget)
}

// newLogger builds the JSON slog logger; LOG_LEVEL maps
// debug|info|warn|warning|error (case-insensitive), anything else is info.
func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(telemetry.NewTraceHandler(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})))
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
