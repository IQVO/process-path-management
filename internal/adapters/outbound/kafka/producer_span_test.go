package kafka_test

import (
	"context"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/process-path-management/internal/adapters/outbound/kafka"
)

type spanWriter struct{ sent []kafkago.Message }

func (w *spanWriter) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	w.sent = append(w.sent, msgs...)
	return nil
}

// One producer span per message, continuing the trace stored on the row; a
// row without one still carries no traceparent.
func TestSend_ProducerSpanContinuesTheStoredTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	writer := &spanWriter{}
	publisher := &kafka.Publisher{Writer: writer}
	for _, traceparent := range []string{"00-" + traceID + "-00f067aa0ba902b7-01", ""} {
		enc := kafka.Encoded{Topic: "t", Trace: kafka.TraceContext{Traceparent: traceparent}}
		if err := publisher.Send(context.Background(), enc); err != nil {
			t.Fatal(err)
		}
	}

	spans := recorder.Ended()
	if len(spans) != 2 || spans[0].SpanKind() != trace.SpanKindProducer || spans[0].Name() != "kafka.publish t" {
		t.Fatalf("spans = %v", spans)
	}
	header := func(m kafkago.Message) string {
		for _, h := range m.Headers {
			if h.Key == "traceparent" {
				return string(h.Value)
			}
		}
		return ""
	}
	want := "00-" + traceID + "-" + spans[0].SpanContext().SpanID().String()
	if got := header(writer.sent[0]); !strings.HasPrefix(got, want) {
		t.Errorf("traceparent = %q, want prefix %q", got, want)
	}
	if got := header(writer.sent[1]); got != "" {
		t.Errorf("an untraced row gained traceparent %q", got)
	}
}
