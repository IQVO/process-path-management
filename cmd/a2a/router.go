package main

import (
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"

	"github.com/claudioed/process-path-management/internal/adapters/httpobs"
	inbounda2a "github.com/claudioed/process-path-management/internal/adapters/inbound/a2a"
	"github.com/claudioed/process-path-management/internal/application/ports"
	"github.com/claudioed/process-path-management/internal/application/usecases"
)

// newAgent composes the A2A surface over the process path repository: the
// SAME read use cases the HTTP and MCP adapters use (GetPath and ListPaths),
// the Agent Card advertising agentURL, and the HTTP router around them. The
// ProcessFlow reads (ADR 0042) run over the flow repository. The adapter never
// writes, so no EventPublisher, UnitOfWork or Clock is wired,
// and it calls no other context and no reports client.
func newAgent(repo ports.ProcessPathRepo, flows ports.ProcessFlowRepo, agentURL, version string) http.Handler {
	deps := inbounda2a.Deps{
		GetPath:   &usecases.GetPath{Repo: repo},
		ListPaths: &usecases.ListPaths{Repo: repo},
	}
	if flows != nil {
		deps.GetProcessFlow = &usecases.GetProcessFlow{Repo: flows}
		deps.ListProcessFlows = &usecases.ListProcessFlows{Repo: flows}
	}
	card := inbounda2a.Card(inbounda2a.Config{AgentURL: agentURL, Version: version})
	return newRouter(inbounda2a.Handler(inbounda2a.NewExecutor(deps)), card)
}

// newRouter wraps the A2A handler in the process's HTTP surface:
//
//   - GET /healthz answers 200 {"status":"ok"}, so the Kubernetes
//     liveness/readiness probes (charts/.../a2a-deployment.yaml) have a cheap
//     target. A2A is unauthenticated by decision, so probes need no
//     credentials, and the route leaks no skill, resource or state.
//   - The Agent Card is served at the well-known path
//     /.well-known/agent-card.json (the discovery contract, ADR 0039).
//   - The JSON-RPC endpoint is mounted at BOTH "/" (the canonical root) and
//     "/a2a" (the fleet's <CTX>_A2A_ENDPOINT convention, mirroring cmd/mcp's
//     dual "/mcp" mount).
func newRouter(a2aHandler http.Handler, card *a2a.AgentCard) http.Handler {
	r := chi.NewRouter()
	httpobs.Use(r, getenv("OTEL_SERVICE_NAME", "process-path-management-a2a"), slog.Default())
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	r.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(card))
	r.Handle("/a2a", a2aHandler)
	r.Handle("/*", a2aHandler)
	return r
}
