package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// A consumed message gets one consumer span continuing the producer's trace;
// a rejected payload is never quoted on it.
func TestConsumeSpan_ContinuesTheProducerTraceWithoutQuotingThePayload(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	// A reader without a group cannot commit, so the handle also fails.
	reader := kafkago.NewReader(kafkago.ReaderConfig{Brokers: []string{"127.0.0.1:1"}, Topic: "t", Partition: 0})
	t.Cleanup(func() { _ = reader.Close() })
	c := &AnalyticsConsumer{Reader: reader, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}

	msg := kafkago.Message{
		Topic: "t",
		Value: []byte(`{"secret-value`),
		Headers: []kafkago.Header{{
			Key:   "traceparent",
			Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
		}},
	}
	if err := c.handleFetchedMessage(context.Background(), msg); err == nil {
		t.Fatal("want the commit error")
	}

	spans := recorder.Ended()
	consume := spans[len(spans)-1]
	if consume.Name() != "kafka.consume t" || consume.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("span = %s %v", consume.Name(), consume.SpanKind())
	}
	if got := consume.Parent().TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("parent trace = %s", got)
	}
	if consume.Status().Code != codes.Error || strings.Contains(consume.Status().Description, "secret") {
		t.Errorf("status = %+v", consume.Status())
	}
}

type fakePgError struct{}

func (fakePgError) Error() string    { return `invalid input "secret-value"` }
func (fakePgError) SQLState() string { return "22P02" }

func TestErrReason_DropsQuotedInput(t *testing.T) {
	_, decodeErr := decodeAnalyticsEvent([]byte(`{"specversion":"1.0","time":"secret-value"}`))
	for _, err := range []error{decodeErr, fakePgError{}, errors.Join(errors.New("apply"), fakePgError{})} {
		if got := errReason(err); got == "" || strings.Contains(got, "secret") {
			t.Errorf("errReason(%v) = %q", err, got)
		}
	}
}
