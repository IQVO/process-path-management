package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/claudioed/process-path-management/internal/application/errdesc"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"github.com/claudioed/process-path-management/internal/adapters/outbound/telemetry"
)

// telemetryFlushTimeout bounds the final export of this short-lived Job.
const telemetryFlushTimeout = 5 * time.Second

// setupTelemetry installs the providers and returns the flush to defer.
func setupTelemetry(ctx context.Context) (func(), error) {
	stopTelemetry, err := telemetry.Setup(ctx,
		getenv("OTEL_SERVICE_NAME", "pathmgmt-seed"),
		getenv("SERVICE_VERSION", "dev"),
		getenv("OTEL_EXPORTER_OTLP_ENDPOINT", telemetry.DefaultOTLPEndpoint))
	if err != nil {
		return nil, err
	}
	return func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), telemetryFlushTimeout)
		defer cancel()
		if err := stopTelemetry(flushCtx); err != nil {
			slog.Warn("telemetry flush failed on exit", "error", errdesc.Safe(err))
		}
	}, nil
}

// tracedSeed runs seed under the Job's root span, so its calls to the service
// form one trace.
func tracedSeed(ctx context.Context, client *api, declared []byte, waitBudget time.Duration) error {
	ctx, span := otel.Tracer("pathmgmt-seed").Start(ctx, "catalogue.seed")
	defer span.End()
	err := seed(ctx, client, declared, waitBudget)
	if err != nil {
		span.SetStatus(codes.Error, "catalogue not converged")
	}
	return err
}
