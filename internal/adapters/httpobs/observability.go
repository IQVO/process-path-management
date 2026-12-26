package httpobs

import (
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"
)

// Use installs the fleet's standard HTTP chain on r, in this order:
// RequestID, otelchi span, request duration and active-request metrics,
// request log, panic recovery. The probes (/healthz, /readyz) fire every few
// seconds per pod and stay out of spans, metrics and logs. Call it before
// registering routes.
func Use(r *chi.Mux, serviceName string, logger *slog.Logger) {
	metricCfg := otelchimetric.NewBaseConfig(serviceName)
	r.Use(
		middleware.RequestID,
		otelchi.Middleware(serviceName, otelchi.WithChiRoutes(r),
			otelchi.WithFilter(func(req *http.Request) bool { return !isProbe(req) })),
		skipProbes(otelchimetric.NewServerRequestDuration(metricCfg)),
		skipProbes(otelchimetric.NewServerActiveRequests(metricCfg)),
		skipProbes(RequestLogger(logger)),
		middleware.Recoverer,
	)
}

func isProbe(r *http.Request) bool {
	return r.URL.Path == "/healthz" || r.URL.Path == "/readyz"
}

// skipProbes applies mw to every request except the probes.
func skipProbes(mw func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		wrapped := mw(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isProbe(r) {
				next.ServeHTTP(w, r)
				return
			}
			wrapped.ServeHTTP(w, r)
		})
	}
}
