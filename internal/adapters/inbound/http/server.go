package http

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"

	"github.com/claudioed/process-path-management/internal/application/usecases"
	"github.com/claudioed/process-path-management/internal/domain/shared"
)

// DefaultServiceName labels this service in logs, spans and metrics when
// the caller does not supply one. It matches the OTel resource's
// service.name.
const DefaultServiceName = "process-path-management"

// Server holds every use case the HTTP adapter depends on.
type Server struct {
	DefinePath     *usecases.DefinePath
	RevisePath     *usecases.RevisePath
	DeactivatePath *usecases.DeactivatePath
	GetPath        *usecases.GetPath
	ListPaths      *usecases.ListPaths
	// DefineCPTSchedule and GetCPTSchedule are optional (ADR 0010): a nil
	// value means the CPT schedule surface is not wired, and the
	// corresponding endpoints are simply never reached (they are always
	// registered on the router; nil use cases would only be a wiring
	// bug, not an expected runtime state — this mirrors how every other
	// use case field here is always populated by the composition root).
	DefineCPTSchedule *usecases.DefineCPTSchedule
	GetCPTSchedule    *usecases.GetCPTSchedule
	// The process-flow surface (ADR 0042). PUT is idempotent by nature, so
	// none of these routes sits behind RequireIdempotencyKey.
	DefineProcessFlow *usecases.DefineProcessFlow
	RetireProcessFlow *usecases.RetireProcessFlow
	GetProcessFlow    *usecases.GetProcessFlow
	ListProcessFlows  *usecases.ListProcessFlows
	// IdempotencyPool wires RequireIdempotencyKey onto POST /process-paths
	// (see idempotency.go). The shipped binary always sets it (Postgres is
	// the only runtime, ADR 0037); it is nil only in handler unit tests
	// that build a Server without a database, where the middleware is
	// skipped because it needs a real pgxpool.Pool to begin its own
	// transaction.
	IdempotencyPool *pgxpool.Pool
	// IdempotencyKeyTTL bounds how old a stored answer may be and still
	// answer a replay (the age guard of ADR 0043's 2026-11-22 addendum;
	// the same TTL the ADR 0018 sweeper purges on). Zero means the shared
	// default, internal/idempotency.KeyTTL (24h); negative disables the
	// guard, which cmd/pathmgmt passes exactly when the
	// IDEMPOTENCY_KEY_TTL housekeeping knob is <= 0 (retention disabled —
	// the pre-addendum behaviour, one knob for both sides).
	IdempotencyKeyTTL time.Duration
	// Readiness backs GET /readyz: the drain gate flipped to not-ready as
	// the FIRST step of shutdown (ADR-0012) plus the Postgres and Kafka
	// checks (NewReadiness, ADR 0037), distinct from /healthz (liveness,
	// never flipped). The shipped binary always builds it with
	// NewReadiness; a nil Readiness (handler unit tests) reports ready.
	Readiness *Readiness
}

// NewRouter builds the chi router for this service's REST API: the
// standard middleware stack (newChiRouter), the health/readiness probes,
// the operation routes and the RFC 7807 not-found handler. A nil logger
// defaults to slog.Default(); an empty serviceName defaults to
// DefaultServiceName.
func NewRouter(s *Server, logger *slog.Logger, serviceName string) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if serviceName == "" {
		serviceName = DefaultServiceName
	}

	r := newChiRouter(logger, serviceName)

	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)

	// POST /process-paths is route-scoped (r.With, not r.Use) behind
	// RequireIdempotencyKey — it is the one mutating endpoint that
	// creates a NEW resource. Its PathId is caller-supplied (not
	// server-generated), so a byte-identical retry would otherwise hit
	// DefinePath's own ErrPathAlreadyExists natural-key check and come
	// back as a confusing 409 Conflict instead of a clean idempotent
	// replay of the original 201 — the middleware fixes exactly that
	// case. The other mutating routes (PUT /process-paths/{pathId},
	// PUT /sites/{siteId}/cpt-schedule) are idempotent-by-PUT-semantics
	// already and are deliberately left unprotected for v1 (see the
	// ADR). The shipped binary always passes the Postgres pool (ADR 0037),
	// so the Idempotency-Key check is always on there; a nil pool exists
	// only so handler unit tests can build a Server without a database.
	if s.IdempotencyPool != nil {
		r.With(RequireIdempotencyKey(s.IdempotencyPool, s.idempotencyOptions()...)).Post("/process-paths", s.handleDefinePath)
	} else {
		r.Post("/process-paths", s.handleDefinePath)
	}
	r.Get("/process-paths", s.handleListPaths)
	r.Get("/process-paths/{pathId}", s.handleGetPath)
	r.Put("/process-paths/{pathId}", s.handleRevisePath)
	r.Delete("/process-paths/{pathId}", s.handleDeactivatePath)

	r.Put("/sites/{siteId}/cpt-schedule", s.handleDefineCPTSchedule)
	r.Get("/sites/{siteId}/cpt-schedule", s.handleGetCPTSchedule)

	r.Get("/process-flows", s.handleListProcessFlows)
	r.Get("/process-flows/{flowId}", s.handleGetProcessFlow)
	r.Put("/process-flows/{flowId}", s.handlePutProcessFlow)
	r.Delete("/process-flows/{flowId}", s.handleRetireProcessFlow)

	// Unroutable requests (e.g. an empty path-id segment, which chi's
	// trie never matches) get the same RFC 7807 shape as every other
	// error this API returns, instead of Go's default text/plain
	// "404 page not found" — the API's own documented 404 content type
	// is application/problem+json.
	r.NotFound(writeRouteNotFound)

	return r
}

// newChiRouter builds the chi router with the service's standard
// middleware stack.
//
// Middleware order matters here (standard-metrics convention, ADR 0019,
// Tier 1 item 2): otelchi runs before RequestLogger so the request
// context already carries a span by the time a line is logged.
// WithChiRoutes resolves the route pattern up front, so spans/metrics
// are labeled "/process-paths/{pathId}" rather than one distinct name
// per path id.
func newChiRouter(logger *slog.Logger, serviceName string) *chi.Mux {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	// Probe endpoints (/healthz) fire every few seconds per pod; excluding them
	// from otelchi spans and the otelchimetric RED histogram keeps dashboards and
	// traces free of health-check noise.
	r.Use(otelchi.Middleware(serviceName, otelchi.WithChiRoutes(r),
		otelchi.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/healthz" })))
	// Emits http.server.request.duration (seconds) per OTel HTTP semantic
	// conventions; no hand-rolled histogram needed.
	requestDuration := otelchimetric.NewServerRequestDuration(otelchimetric.NewBaseConfig(serviceName))
	r.Use(func(next http.Handler) http.Handler {
		instrumented := requestDuration(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/healthz" {
				next.ServeHTTP(w, req)
				return
			}
			instrumented.ServeHTTP(w, req)
		})
	})
	r.Use(RequestLogger(logger))
	r.Use(middleware.Recoverer)
	r.Use(corsMiddleware())
	// A NUL (U+0000) in the path or a body is a client error here, never a
	// Postgres 22021 -> 500 (ADR 0037); it runs before the route-scoped
	// idempotency middleware so a rejected request never records its key.
	r.Use(rejectNUL)
	return r
}

// writeRouteNotFound answers a request no operation of this API matches with
// the 404 route-not-found problem. NotFound uses it for unrouted paths, and
// handleDefineCPTSchedule uses it for an empty siteId segment: chi matches
// "/sites//cpt-schedule" with siteId == "" (unlike an empty trailing segment),
// but the contract (SiteIdPathParam minLength 1, defineCPTSchedule 404) says it
// is no route.
func writeRouteNotFound(w http.ResponseWriter, r *http.Request) {
	writeProblem(w, http.StatusNotFound, problemRouteNotFound, "the request path does not match any operation in this API", r.URL.Path)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{statusKey: "ok"})
}

func (s *Server) handleDefinePath(w http.ResponseWriter, r *http.Request) {
	var req defineProcessPathRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	destinationLocationRole, err := shared.ParseDestinationLocationRole(req.DestinationLocationRole)
	if err != nil {
		writeError(w, r, err)
		return
	}
	cycleTimeP95, err := parseCycleTimeP95(req.CycleTimeP95)
	if err != nil {
		writeError(w, r, err)
		return
	}
	intake, err := shared.ParseIntake(req.Intake)
	if err != nil {
		writeError(w, r, err)
		return
	}

	p, err := s.DefinePath.Execute(r.Context(), shared.PathId(req.PathId), req.MatchPrefix, req.Direct, toCapabilities(req.RequiredCapabilities), destinationLocationRole, cycleTimeP95, toEligibility(req.Eligibility), intake)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, toProcessPathResponse(p))
}

func (s *Server) handleGetPath(w http.ResponseWriter, r *http.Request) {
	pathId := shared.PathId(chi.URLParam(r, "pathId"))

	p, err := s.GetPath.Execute(r.Context(), pathId)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toProcessPathResponse(p))
}

func (s *Server) handleRevisePath(w http.ResponseWriter, r *http.Request) {
	pathId := shared.PathId(chi.URLParam(r, "pathId"))

	var req reviseProcessPathRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	cycleTimeP95, err := parseCycleTimeP95(req.CycleTimeP95)
	if err != nil {
		writeError(w, r, err)
		return
	}
	intake, err := toOptionalIntake(req.Intake)
	if err != nil {
		writeError(w, r, err)
		return
	}

	p, err := s.RevisePath.Execute(r.Context(), pathId, req.MatchPrefix, toCapabilities(req.RequiredCapabilities), cycleTimeP95, toEligibility(req.Eligibility), intake)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toProcessPathResponse(p))
}

func (s *Server) handleDeactivatePath(w http.ResponseWriter, r *http.Request) {
	pathId := shared.PathId(chi.URLParam(r, "pathId"))

	if err := s.DeactivatePath.Execute(r.Context(), pathId); err != nil {
		writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleDefineCPTSchedule(w http.ResponseWriter, r *http.Request) {
	siteId := shared.SiteId(chi.URLParam(r, "siteId"))
	if siteId == "" {
		writeRouteNotFound(w, r)
		return
	}

	var req defineCPTScheduleRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	cutoffs, err := toCutoffs(req.Cutoffs)
	if err != nil {
		writeError(w, r, err)
		return
	}

	sched, err := s.DefineCPTSchedule.Execute(r.Context(), siteId, req.Timezone, cutoffs)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCPTScheduleResponse(sched))
}

func (s *Server) handleGetCPTSchedule(w http.ResponseWriter, r *http.Request) {
	siteId := shared.SiteId(chi.URLParam(r, "siteId"))

	sched, err := s.GetCPTSchedule.Execute(r.Context(), siteId)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toCPTScheduleResponse(sched))
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dest any) bool {
	if err := json.NewDecoder(r.Body).Decode(dest); err != nil {
		writeProblem(w, http.StatusBadRequest, problemBodyInvalidJSON, err.Error(), r.URL.Path)
		return false
	}
	return true
}

// writeError writes a domain/application error as an RFC 7807
// (application/problem+json) response.
func writeError(w http.ResponseWriter, r *http.Request, err error) {
	writeProblem(w, statusFor(err), problemFor(err), err.Error(), r.URL.Path)
}

// writeProblem is the service's one RFC 7807 writer: it also marks the
// idempotency middleware's capturing writer with the problem type's replay
// class (replay_class.go), so the middleware knows — from the class alone,
// no slug list and no status range beyond 2xx/5xx — whether the answer is
// stored and replayed (FINAL, OUTCOME) or released (RETRYABLE). Every other
// writer is a no-op mark: there is nothing to mark outside the middleware.
func writeProblem(w http.ResponseWriter, status int, info problemInfo, detail, instance string) {
	markReplayClass(w, info.class)
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problemDetails{
		Type:     problemBaseURI + info.slug,
		Title:    info.title,
		Status:   status,
		Detail:   detail,
		Instance: instance,
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// corsMiddleware allows the operator-facing SPA (this service's own
// future path-mgmt-mfe remote, plus warehouse-console) to call this API
// directly from the browser. CORS_ALLOWED_ORIGINS overrides the
// local-dev default (comma-separated) for staging/prod deployments.
// Includes PUT/DELETE (unlike a read-mostly service's CORS policy)
// since operators mutate paths directly from the browser.
// Idempotency-Key is allowed because the SPA's POST /process-paths
// sends one (ADR 0011): without the header here the browser's preflight
// would reject the request before it ever reached the middleware.
func corsMiddleware() func(http.Handler) http.Handler {
	return cors.Handler(cors.Options{
		AllowedOrigins:   allowedOrigins(),
		AllowedMethods:   []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete},
		AllowedHeaders:   []string{"Content-Type", "Authorization", IdempotencyKeyHeader},
		AllowCredentials: false,
		MaxAge:           300,
	})
}

// allowedOrigins resolves the browser origins permitted to call this
// service, from CORS_ALLOWED_ORIGINS (comma-separated) or the local-dev
// default.
func allowedOrigins() []string {
	if v := os.Getenv("CORS_ALLOWED_ORIGINS"); v != "" {
		return strings.Split(v, ",")
	}
	return []string{"http://localhost:5173", "http://localhost:5189"}
}

// parseStrictBool accepts exactly "true" or "false" -- the only spellings
// of a JSON-Schema/OpenAPI `boolean` query parameter. strconv.ParseBool is
// far more lenient ("1", "t", "T", "F", "TRUE", ...), so GET
// /process-paths?all=F used to answer 200 for a value the published
// contract says is invalid (found by the Schemathesis contract job).
func parseStrictBool(v string) (bool, error) {
	switch v {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("%q is not a boolean (want true or false)", v)
	}
}
