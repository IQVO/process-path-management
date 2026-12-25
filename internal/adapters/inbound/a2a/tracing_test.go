package a2a

import (
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

// One span per skill: the client-chosen id and the problem detail (which
// quotes client text) never reach it.
func TestSkillSpan_BoundedNameAndNoClientText(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	newWire(t, depsOver(seededRepo(t))).skill(t, "secret-value", map[string]any{})

	spans := recorder.Ended()
	for _, span := range spans {
		if span.InstrumentationScope().Name != tracerName {
			continue
		}
		status := span.Status()
		if span.Name() != "a2a.skill unknown" || status.Code != codes.Error || status.Description != "Unknown skill" {
			t.Fatalf("span = %q %+v", span.Name(), status)
		}
		return
	}
	t.Fatalf("no skill span among %d spans", len(spans))
}
