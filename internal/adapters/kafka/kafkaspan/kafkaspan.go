// Package kafkaspan opens the producer and consumer spans around this
// service's Kafka messages; kafka-go has no instrumentation of its own.
// Trace context travels in the W3C traceparent/tracestate headers (ADR 0027).
// Span statuses are fixed reasons: error texts can quote message content.
package kafkaspan

import (
	"context"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	tracerName        = "github.com/claudioed/process-path-management/internal/adapters/kafka/kafkaspan"
	headerTraceparent = "traceparent"
)

// headerCarrier adapts Kafka headers to the propagation carrier.
type headerCarrier struct{ headers *[]kafkago.Header }

func (c headerCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(key, value string) {
	for i, h := range *c.headers {
		if h.Key == key {
			(*c.headers)[i].Value = []byte(value)
			return
		}
	}
	*c.headers = append(*c.headers, kafkago.Header{Key: key, Value: []byte(value)})
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(*c.headers))
	for _, h := range *c.headers {
		keys = append(keys, h.Key)
	}
	return keys
}

// Extract returns ctx carrying the trace context of headers, if any.
func Extract(ctx context.Context, headers []kafkago.Header) context.Context {
	return propagation.TraceContext{}.Extract(ctx, headerCarrier{&headers})
}

// StartPublish starts the producer span of one message, a child of the span
// in ctx. When headers already carry a traceparent it is replaced with the
// producer span's; a message without one is left without one.
func StartPublish(ctx context.Context, topic string, headers *[]kafkago.Header) (context.Context, trace.Span) {
	ctx, span := start(ctx, "publish", topic, trace.SpanKindProducer, semconv.MessagingOperationTypeSend)
	carrier := headerCarrier{headers}
	if carrier.Get(headerTraceparent) != "" {
		propagation.TraceContext{}.Inject(ctx, carrier)
	}
	return ctx, span
}

// StartConsume starts the consumer span of msg, a child of its producer span.
func StartConsume(ctx context.Context, msg kafkago.Message) (context.Context, trace.Span) {
	return start(Extract(ctx, msg.Headers), "consume", msg.Topic, trace.SpanKindConsumer, semconv.MessagingOperationTypeProcess)
}

func start(ctx context.Context, op, topic string, kind trace.SpanKind, opType attribute.KeyValue) (context.Context, trace.Span) {
	return otel.Tracer(tracerName).Start(ctx, "kafka."+op+" "+topic,
		trace.WithSpanKind(kind),
		trace.WithAttributes(
			semconv.MessagingSystemKey.String("kafka"),
			semconv.MessagingOperationName(op),
			opType,
			semconv.MessagingDestinationName(topic),
		),
	)
}

// End ends span, marking it failed with reason when err is not nil.
func End(span trace.Span, err error, reason string) {
	if err != nil {
		span.SetStatus(codes.Error, reason)
	}
	span.End()
}
