//go:build integration

package analyticsstore_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/process-path-management/internal/adapters/outbound/analyticsstore"
	"github.com/claudioed/process-path-management/internal/adapters/outbound/postgres"
)

type queryer interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Close()
}

// Both pool constructors trace queries without parameter values, and an error
// quoting a value stays off the span.
func TestPools_TraceQueriesWithoutValues(t *testing.T) {
	url, _ := analyticsDB(t)
	ctx := context.Background()
	pools := map[string]func() (queryer, error){
		"oltp":      func() (queryer, error) { return postgres.NewPool(ctx, url) },
		"analytics": func() (queryer, error) { return analyticsstore.NewPool(ctx, url) },
	}
	for name, open := range pools {
		t.Run(name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			otel.SetTracerProvider(provider)
			t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

			pool, err := open()
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			parent, root := provider.Tracer("test").Start(ctx, "root")
			var n int
			if err := pool.QueryRow(parent, "SELECT $1::text::int", "secret-value").Scan(&n); err == nil {
				t.Fatal("want a data exception")
			}
			root.End()

			assertQuerySpansClean(t, recorder.Ended(), "secret-value")
		})
	}
}

// assertQuerySpansClean fails when an otelpgx span carries value or an error
// status, or when there is no otelpgx span at all.
func assertQuerySpansClean(t *testing.T, spans []sdktrace.ReadOnlySpan, value string) {
	t.Helper()
	queried := false
	for _, span := range spans {
		if !strings.HasPrefix(span.InstrumentationScope().Name, "github.com/exaring/otelpgx") {
			continue
		}
		queried = true
		if strings.Contains(spanText(span), value) || span.Status().Code == codes.Error {
			t.Errorf("span %q carries the value or the error: %s", span.Name(), spanText(span))
		}
	}
	if !queried {
		t.Fatal("no otelpgx span recorded")
	}
}

// spanText is every text a span exports.
func spanText(span sdktrace.ReadOnlySpan) string {
	text := span.Name() + span.Status().Description
	attrs := span.Attributes()
	for _, e := range span.Events() {
		attrs = append(attrs, e.Attributes...)
	}
	for _, a := range attrs {
		text += a.Value.String()
	}
	return text
}
