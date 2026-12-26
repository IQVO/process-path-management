package httpobs_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/process-path-management/internal/adapters/httpobs"
)

func TestUse_OneSpanPerRequestNamedByRoute_ProbesExcluded(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	r := chi.NewRouter()
	httpobs.Use(r, "svc", slog.New(slog.NewTextHandler(io.Discard, nil)))
	for _, p := range []string{"/healthz", "/readyz", "/things/{id}"} {
		r.Get(p, func(http.ResponseWriter, *http.Request) {})
	}
	for _, p := range []string{"/healthz", "/readyz", "/things/42"} {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, p, nil))
	}

	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "/things/{id}" {
		t.Fatalf("spans = %v, want exactly one named /things/{id}", spans)
	}
}
