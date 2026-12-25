#!/usr/bin/env bash
# Chart render assertions for process-path-management (run by the
# `chart-tests` CI job and `make chart-test`). Needs only helm.
#
# The chart deploys the REAL runtime of this context (ADR 0037: Postgres and
# Kafka are the only runtime, no in-memory mode, no log sink), so the mandatory
# configuration has no silent default, no permissive/off mode is ever rendered
# and the env the binaries read is the env the chart renders.
#
#   bash charts/process-path-management/tests/render_test.sh
set -euo pipefail

chart_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_dir="$(cd "$chart_dir/../.." && pwd)"
release=process-path-management
# Dummy values, no password: the chart refuses to render without a database
# source and brokers; none of them is ever dialled.
required=(--set "database.url=postgres://u@example.invalid:5432/db" --set "kafka.brokers=kafka.example.invalid:9092")

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

render() {
  helm template "$release" "$chart_dir" "${required[@]}" "$@"
}

env_value() { # env_value <rendered> <NAME>
  grep -A1 "name: $2\$" <<<"$1" | grep -m1 'value:' | sed -E 's/.*value: "?//; s/"$//'
}

api_deployment="$(render --show-only templates/deployment.yaml)"
configmap="$(render --show-only templates/configmap.yaml)"
configmap_name="$(awk '/^  name:/ {print $2; exit}' <<<"$configmap")"

# D14 (2026-10-12): the api Deployment (cmd/pathmgmt, the only binary that
# reads every key of the chart ConfigMap) mounts it with envFrom, or a
# config.* value that only reaches the ConfigMap silently does nothing.
grep -A3 'envFrom:' <<<"$api_deployment" | grep -q 'configMapRef:' \
  || fail "api Deployment does not mount the ConfigMap via envFrom"
grep -A3 'envFrom:' <<<"$api_deployment" | grep -q "name: $configmap_name" \
  || fail "api Deployment envFrom does not reference ConfigMap $configmap_name"

# A tuned config value reaches the ConfigMap.
tuned="$(render --set config.corsAllowedOrigins=https://ops.example --show-only templates/configmap.yaml)"
grep -q 'CORS_ALLOWED_ORIGINS: "https://ops.example"' <<<"$tuned" \
  || fail "config.corsAllowedOrigins is not rendered into the ConfigMap"

# D12 / ADR 0030: the outbox relay attempt cap defaults to 20 and is
# tunable (0 = unlimited) through config.outboxMaxAttempts.
grep -q 'OUTBOX_MAX_ATTEMPTS: "20"' <<<"$configmap" \
  || fail "OUTBOX_MAX_ATTEMPTS default 20 missing from the ConfigMap"
grep -A1 'name: OUTBOX_MAX_ATTEMPTS' <<<"$api_deployment" | grep -q 'value: "20"' \
  || fail "api Deployment does not set OUTBOX_MAX_ATTEMPTS"
unlimited="$(render --set config.outboxMaxAttempts=0)"
grep -q 'OUTBOX_MAX_ATTEMPTS: "0"' <<<"$unlimited" || fail "config.outboxMaxAttempts=0 is not rendered"

# D15: a zero housekeeping interval reaches the api pod as is (0 disables
# the sweeper, ADR 0018).
no_sweep="$(render --set config.housekeeping.interval=0s --show-only templates/deployment.yaml)"
grep -A1 'name: HOUSEKEEPING_INTERVAL' <<<"$no_sweep" | grep -q 'value: "0s"' \
  || fail "config.housekeeping.interval=0s is not rendered"

analytics_args=(--set analytics.enabled=true --set mcp.enabled=true --set a2a.enabled=true --set analytics.database.projectorUrl=postgres://projector@example.invalid:5432/a)

# D21 (ADR 0029): the projector and reports binaries call telemetry.Setup,
# so they always get LOG_LEVEL, ENVIRONMENT and SERVICE_VERSION, even with
# OTLP export disabled.
for template in projector-deployment.yaml reports-deployment.yaml; do
  rendered="$(render "${analytics_args[@]}" --set otel.enabled=false --set environment=staging --show-only "templates/$template")"
  grep -A1 'name: ENVIRONMENT' <<<"$rendered" | grep -q 'value: "staging"' \
    || fail "$template does not set ENVIRONMENT without otel.enabled"
  grep -q 'name: LOG_LEVEL' <<<"$rendered" || fail "$template does not set LOG_LEVEL"
  grep -q 'name: SERVICE_VERSION' <<<"$rendered" || fail "$template does not set SERVICE_VERSION"
done

# The other workloads read their own explicit env and must NOT inherit the
# api's HTTP_ADDR / OTEL_SERVICE_NAME from the ConfigMap.
for template in reports-deployment.yaml projector-deployment.yaml mcp-deployment.yaml a2a-deployment.yaml; do
  if render "${analytics_args[@]}" --show-only "templates/$template" | grep -q 'configMapRef:'; then
    fail "$template must not mount the api ConfigMap"
  fi
done

# --- ADR 0037: the mandatory configuration is rendered from values ---------------------
[[ "$(env_value "$api_deployment" KAFKA_BROKERS)" == "kafka.example.invalid:9092" ]] || fail "KAFKA_BROKERS is not rendered from kafka.brokers"
[[ "$(env_value "$api_deployment" EVENT_PUBLISHER)" == "kafka" ]] || fail "EVENT_PUBLISHER must default to kafka"
grep -q '^  EVENT_PUBLISHER: "kafka"' <<<"$configmap" || fail "the ConfigMap must carry EVENT_PUBLISHER=kafka"
grep -q '^  KAFKA_BROKERS: "kafka.example.invalid:9092"' <<<"$configmap" || fail "the ConfigMap must carry KAFKA_BROKERS"
grep -A4 'name: DATABASE_URL$' <<<"$api_deployment" | grep -q 'secretKeyRef:' || fail "DATABASE_URL must come from a Secret (secretKeyRef)"
if grep -qE '^  (MIGRATIONS_)?DATABASE_URL:' <<<"$configmap"; then fail "a DSN must never land in the ConfigMap"; fi
# warehouse-infra still passes the pre-ADR-0037 switch kafka.enabled (as the string 'true'): it must keep rendering.
render --set kafka.enabled=true --show-only templates/deployment.yaml >/dev/null || fail "kafka.enabled=true (set by warehouse-infra) must keep rendering"
render --set-string kafka.enabled=true --show-only templates/deployment.yaml >/dev/null || fail "kafka.enabled='true' (set by warehouse-infra) must keep rendering"

# --- no in-memory / permissive / log mode, ever --------------------------------------
all_docs="$(render "${analytics_args[@]}" --set frontend.enabled=true)"
notes="$(render --show-only templates/NOTES.txt 2>/dev/null || true)"
if grep -qiE 'value: "?(permissive|log)"?$' <<<"$all_docs"; then fail "the render carries permissive/log, which the binaries reject at boot"; fi
if grep -q 'DATABASE_URL: ""' <<<"$all_docs"; then fail "an empty DATABASE_URL must never be rendered"; fi
if grep -qiE 'in-memory adapters|IN-MEMORY adapters|running with' <<<"$all_docs"$'\n'"$notes"; then fail "the render mentions an in-memory mode"; fi
if grep -E '(name: |^  )[A-Z_]+_MODE' <<<"$all_docs" | grep -q .; then
  fail "the render carries a *_MODE variable: process-path-management has none"
fi

# --- probes: /healthz liveness (and startup), /readyz readiness ----------------------
probe_block() { # probe_block <probeName> <rendered deployment>
  awk -v p="$1:" '$1 == p {f=1; next} f && /^          [a-zA-Z]/ {exit} f {print}' <<<"$2"
}
grep -q 'path: /healthz' <<<"$(probe_block livenessProbe "$api_deployment")" || fail "livenessProbe must hit /healthz"
grep -q 'path: /healthz' <<<"$(probe_block startupProbe "$api_deployment")" || fail "startupProbe must hit /healthz"
grep -q 'path: /readyz' <<<"$(probe_block readinessProbe "$api_deployment")" || fail "readinessProbe must hit /readyz"

# --- graceful shutdown room ----------------------------------------------------------
grace="$(awk '/terminationGracePeriodSeconds:/ {print $2; exit}' <<<"$api_deployment")"
(( grace >= 20 )) || fail "terminationGracePeriodSeconds is $grace; want at least 20 (10 s shared drain budget + 5 s telemetry flush)"

# --- the mandatory env of every binary is rendered -----------------------------------
mcp_dep="$(render --set mcp.enabled=true --show-only templates/mcp-deployment.yaml)"
grep -A4 'name: DATABASE_URL$' <<<"$mcp_dep" | grep -q 'secretKeyRef:' || fail "the mcp DATABASE_URL must come from a Secret"
# --- the A2A agent (ADR 0039): read-only, same Postgres, port 8093 ----------------------
a2a_dep="$(render --set a2a.enabled=true --show-only templates/a2a-deployment.yaml)"
grep -A4 'name: DATABASE_URL$' <<<"$a2a_dep" | grep -q 'secretKeyRef:' || fail "the a2a DATABASE_URL must come from a Secret"
[[ "$(env_value "$a2a_dep" A2A_ADDR)" == ":8093" ]] || fail "the a2a agent must listen on :8093 (8090 is mcp, 8091 the projector admin, 8092 the reports API)"
grep -q 'command: \["/app/a2a"\]' <<<"$a2a_dep" || fail "the a2a Deployment must run /app/a2a"
# The Agent Card must advertise a dialable absolute URL: it defaults to the
# release's in-cluster Service DNS (namespace-derived, so pattern-match) and
# stays overridable.
a2a_url="$(env_value "$a2a_dep" A2A_AGENT_URL || true)" # missing var must reach the fail message below, not abort under set -e
[[ "$a2a_url" =~ ^http://[a-z0-9.-]+-a2a\.[a-z0-9-]+\.svc\.cluster\.local:8093/$ ]] || fail "A2A_AGENT_URL default is not the in-cluster Service DNS: $a2a_url"
a2a_override="$(render --set a2a.enabled=true --set a2a.agentUrl=http://gw.example/api/a2a/process-path-management/ --show-only templates/a2a-deployment.yaml)"
[[ "$(env_value "$a2a_override" A2A_AGENT_URL || true)" == "http://gw.example/api/a2a/process-path-management/" ]] || fail "a2a.agentUrl does not override A2A_AGENT_URL"
# A2A is off by default: no a2a resource renders unless asked for.
if render --show-only templates/a2a-deployment.yaml 2>/dev/null | grep -q 'kind: Deployment'; then fail "the a2a Deployment rendered with default values"; fi
if render | grep -q -- '-a2a'; then fail "an a2a resource rendered with default values"; fi
proj="$(render "${analytics_args[@]}" --show-only templates/projector-deployment.yaml)"
reports="$(render "${analytics_args[@]}" --show-only templates/reports-deployment.yaml)"
[[ "$(env_value "$proj" KAFKA_BROKERS)" == "kafka.example.invalid:9092" ]] || fail "the projector KAFKA_BROKERS is not rendered from kafka.brokers"

# --- catalogue seed hook Job (ADR 0044): ships dark, converges through the own Service ---
# Off by default: nothing renders, and the default render never mentions the Job.
if render --show-only templates/catalogue-seed-job.yaml 2>/dev/null | grep -q 'kind: Job'; then
  fail "the catalogue seed Job rendered with default values (catalogueSeed.enabled must default to false)"
fi
if render | grep -qE 'catalogue-seed|pathmgmt-seed'; then fail "a catalogue seed resource rendered with default values"; fi
seed_job="$(render --set catalogueSeed.enabled=true --show-only templates/catalogue-seed-job.yaml)"
grep -q '^kind: Job$' <<<"$seed_job" || fail "catalogueSeed.enabled=true must render a Job"
grep -q 'helm.sh/hook: post-install,post-upgrade$' <<<"$seed_job" || fail "the catalogue seed Job must be a post-install,post-upgrade hook"
grep -q 'helm.sh/hook-delete-policy: before-hook-creation$' <<<"$seed_job" || fail "the catalogue seed Job must delete its predecessor before hook creation"
grep -q 'restartPolicy: Never$' <<<"$seed_job" || fail "the catalogue seed Job must not restart its pod in place"
grep -q 'command: \["/app/pathmgmt-seed"\]$' <<<"$seed_job" || fail "the catalogue seed Job must run /app/pathmgmt-seed"
grep -q 'image: "process-path-management:0.1.0"' <<<"$seed_job" || fail "the catalogue seed Job must run the api image and tag"
[[ "$(env_value "$seed_job" SEED_BASE_URL)" == "http://process-path-management:80" ]] \
  || fail "SEED_BASE_URL must be the release's own Service: http://<fullname>:<service.port>"
seed_override="$(render --set catalogueSeed.enabled=true --set fullnameOverride=ppm --set service.port=8081 --show-only templates/catalogue-seed-job.yaml)"
[[ "$(env_value "$seed_override" SEED_BASE_URL)" == "http://ppm:8081" ]] || fail "SEED_BASE_URL must follow fullnameOverride and service.port"
if grep -q 'configMapRef:' <<<"$seed_job"; then fail "the catalogue seed Job must not mount the api ConfigMap"; fi
# The Job and the api Deployment of one release must share the image: the seed converges the release it ships in.
[[ "$(awk '/^          image: /{print $2; exit}' <<<"$api_deployment")" == "$(awk '/^          image: /{print $2; exit}' <<<"$seed_job")" ]] \
  || fail "the catalogue seed Job image differs from the api Deployment image"

# --- observability: every component exports, under its own service name (ADR 0048) ----
for pair in "deployment:process-path-management" "mcp-deployment:process-path-management-mcp" "a2a-deployment:process-path-management-a2a" \
  "projector-deployment:pathmgmt-projector" "reports-deployment:pathmgmt-reports" "catalogue-seed-job:pathmgmt-seed"; do
  rendered="$(render "${analytics_args[@]}" --set catalogueSeed.enabled=true --show-only "templates/${pair%%:*}.yaml")"
  for var in OTEL_EXPORTER_OTLP_ENDPOINT OTEL_SERVICE_NAME SERVICE_VERSION ENVIRONMENT; do
    grep -qE "(name: |^  )$var(:|$)" <<<"$rendered$'\n'$([[ $pair == deployment:* ]] && echo "$configmap")" || fail "${pair%%:*} does not render $var"
  done
  grep -q "${pair#*:}" <<<"$rendered$'\n'$configmap" || fail "${pair%%:*} does not name its service ${pair#*:}"
done

# --- chart vs binary ---------------------------------------------------------------------
# Every mandatory variable a binary's boot config demands (ADR 0037) is
# rendered by its Deployment: a new mandatory variable fails until the chart
# carries it.
scan_required() { # scan_required <cmd dir name>: the VARs a binary reports as "<VAR> is required"
  # The regex allows digits: A2A_AGENT_URL would otherwise be read as A_AGENT_URL.
  grep -hoE 'errors.New\("[A-Z][A-Z0-9_]+ is required' "$repo_dir"/cmd/"$1"/*.go | sed -E 's/errors.New\("//; s/ is required//' | sort -u
}
for pair in "pathmgmt:$api_deployment" "mcp:$mcp_dep" "a2a:$a2a_dep" "pathmgmt-projector:$proj" "pathmgmt-reports:$reports" "pathmgmt-seed:$seed_job"; do
  bin="${pair%%:*}"
  rendered="${pair#*:}"
  vars="$(scan_required "$bin")"
  [[ -n "$vars" ]] || fail "found no mandatory variables in cmd/$bin; the scan is looking in the wrong place"
  for var in $vars; do
    grep -q "name: $var\$" <<<"$rendered" || fail "the $bin Deployment does not render $var, which cmd/$bin requires"
  done
done

# --- refusals: the mandatory values name themselves ----------------------------------
expect_refusal() { # expect_refusal <why> <needle> <helm args...>
  local why="$1" needle="$2" err; shift 2
  if err="$(helm template "$release" "$chart_dir" "$@" 2>&1)"; then
    fail "the chart must refuse to render: $why"
  fi
  grep -qF -- "$needle" <<<"$err" || fail "the refusal for '$why' does not name '$needle':
$err"
}
base=("${required[@]}")
expect_refusal "nothing set" "database.url or database.existingSecret"
expect_refusal "no database source" "database.url or database.existingSecret" --set kafka.brokers=k:9092
expect_refusal "no brokers" "kafka.brokers" --set database.url=postgres://u@h/db
expect_refusal "the log publisher" "config.eventPublisher" "${base[@]}" --set config.eventPublisher=log
expect_refusal "an unknown publisher" "the only publisher" "${base[@]}" --set config.eventPublisher=rabbit
expect_refusal "kafka switched off" "Kafka cannot be switched off" "${base[@]}" --set kafka.enabled=false
expect_refusal "kafka switched off with a string" "Kafka cannot be switched off" "${base[@]}" --set-string kafka.enabled=false
expect_refusal "a short grace period" "terminationGracePeriodSeconds" "${base[@]}" --set terminationGracePeriodSeconds=10
expect_refusal "the log publisher through extraEnv" "EVENT_PUBLISHER" "${base[@]}" --set 'extraEnv[0].name=EVENT_PUBLISHER' --set 'extraEnv[0].value=log'
expect_refusal "a *_MODE through extraEnv" "*_MODE" "${base[@]}" --set 'extraEnv[0].name=FULFILLMENT_MODE' --set 'extraEnv[0].value=permissive'
# The MCP server needs the database on its own too.
expect_refusal "mcp without a database" "database.url or database.existingSecret" --set mcp.enabled=true --set kafka.brokers=k:9092

# --- what warehouse-infra sets keeps working -----------------------------------------
# tests/warehouse-infra-values.yaml mirrors helm-values/process-path-management.yaml +
# _platform.yaml + kind-resources/process-path-management.yaml of warehouse-infra:
# kafka.enabled='true', eventPublisher=kafka, the existing database secret, the
# analytics secret, mcp and frontend on, empty extraEnv, the /readyz readiness
# probe and the platform brokers. Infra needs NO values change.
infra=(-f "$chart_dir/tests/warehouse-infra-values.yaml")
infra_all="$(helm template "$release" "$chart_dir" "${infra[@]}")" || fail "the warehouse-infra values no longer render"
infra_api="$(helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/deployment.yaml)"
[[ "$(env_value "$infra_api" KAFKA_BROKERS)" == "kafka.warehouse-systems.svc.cluster.local:9092" ]] || fail "infra values: KAFKA_BROKERS"
[[ "$(env_value "$infra_api" EVENT_PUBLISHER)" == "kafka" ]] || fail "infra values: EVENT_PUBLISHER"
grep -q 'process-path-management-db' <<<"$infra_api" || fail "infra values: DATABASE_URL must come from the process-path-management-db secret"
infra_proj="$(helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/projector-deployment.yaml)"
[[ "$(env_value "$infra_proj" KAFKA_BROKERS)" == "kafka.warehouse-systems.svc.cluster.local:9092" ]] || fail "infra values: projector KAFKA_BROKERS"
for component in api analytics-projector analytics-reports mcp a2a frontend; do
  grep -q "app.kubernetes.io/component: $component" <<<"$infra_all" || fail "infra values: component $component not rendered"
done

helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/a2a-deployment.yaml >/dev/null || fail "infra values: a2a"
helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/a2a-route.yaml | grep -q "replacePrefixMatch: /$" || fail "infra values: the a2a route must rewrite to /"

echo "process-path-management chart render assertions passed"
