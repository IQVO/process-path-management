package mcp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/process-path-management/internal/application/usecases"
)

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	return recorder
}

func connect(t *testing.T, server *sdk.Server) *sdk.ClientSession {
	t.Helper()
	ctx := context.Background()
	clientSide, serverSide := sdk.NewInMemoryTransports()
	if _, err := server.Connect(ctx, serverSide, nil); err != nil {
		t.Fatal(err)
	}
	session, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "1"}, nil).Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

// One span per tools/call, including refused ones, with a bounded name and no
// error text.
func TestEveryToolCallGetsOneSpan(t *testing.T) {
	recorder := recordSpans(t)
	server := sdk.NewServer(&sdk.Implementation{Name: "t", Version: "1"}, nil)
	server.AddReceivingMiddleware(traceToolCalls)
	addTool(server, &sdk.Tool{Name: "get_process_path"}, func(context.Context, struct{}) (struct{}, error) {
		return struct{}{}, errors.New("secret-value")
	})
	session := connect(t, server)

	_, _ = session.CallTool(context.Background(), &sdk.CallToolParams{Name: "get_process_path"})
	_, _ = session.CallTool(context.Background(), &sdk.CallToolParams{Name: "client-chosen"})

	spans := recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	for i, want := range []string{"mcp.tool get_process_path", "mcp.tool unknown"} {
		status := spans[i].Status()
		if spans[i].Name() != want || status.Code != codes.Error || status.Description != "tool call failed" {
			t.Errorf("span %d = %q %+v", i, spans[i].Name(), status)
		}
	}
}

// Every tool the fully wired server offers reports under its own name.
func TestToolSpanNamesCoverTheOfferedTools(t *testing.T) {
	deps := Deps{
		GetCPTSchedule:   &usecases.GetCPTSchedule{},
		GetProcessFlow:   &usecases.GetProcessFlow{},
		ListProcessFlows: &usecases.ListProcessFlows{},
		Reports:          NewReportsRESTClient("http://reports", nil),
	}
	listed, err := connect(t, NewServer(deps)).ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Tools) != len(toolSpanNames) {
		t.Errorf("server offers %d tools, toolSpanNames has %d", len(listed.Tools), len(toolSpanNames))
	}
	for _, tool := range listed.Tools {
		if !toolSpanNames[tool.Name] {
			t.Errorf("tool %q is missing from toolSpanNames", tool.Name)
		}
	}
}

func TestReportsClient_PropagatesTheTrace(t *testing.T) {
	recordSpans(t)
	var got string
	reports := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("traceparent")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(reports.Close)

	if _, err := NewReportsRESTClient(reports.URL, nil).GetFreshness(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got == "" {
		t.Fatal("the reports request carried no traceparent")
	}
}
