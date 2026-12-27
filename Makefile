# Makefile — the local quality gate for process-path-management.
#
# Every target below mirrors a sensor in .github/workflows/ci.yml, so the
# same feedback CI gives you post-push is available locally, pre-commit.

GO                 ?= go
GOLANGCI_LINT      ?= golangci-lint
GOLANGCI_VERSION   := v2.14.0

COVERAGE_OUT       := coverage.out
COVERAGE_PKGS      := ./internal/domain/...,./internal/application/...,./internal/analytics/...
COVERAGE_THRESHOLD := 90

# Every class-A aggregate package (PBT.md "Model-based coverage") plus the shared
# value objects: each is mutated on its own on every PR (mutation-fast, CI runs
# `make mutation-fast`), so a weak package cannot hide behind the domain-wide score.
MUTATION_FAST_PKGS := ./internal/domain/cptschedule ./internal/domain/processflow ./internal/domain/processpath ./internal/domain/shared

.DEFAULT_GOAL := help

.PHONY: help build vet fmt fmt-check lint test coverage bdd arch-test integration mutation mutation-fast api-lint vuln contract chart-test check check-all

help:
	@echo "process-path-management — local quality gate (targets mirror .github/workflows/ci.yml)"
	@echo ""
	@echo "  help              Print this list of targets (default target)"
	@echo "  build             go build ./..."
	@echo "  vet               go vet ./..."
	@echo "  fmt               gofmt -w . — format the tree in place"
	@echo "  fmt-check         Fail if gofmt -l . is non-empty (the CI-style check)"
	@echo "  lint              golangci-lint run ./... (pinned $(GOLANGCI_VERSION) in CI)"
	@echo "  test              go test ./... -race"
	@echo "  coverage          CI coverage command + the $(COVERAGE_THRESHOLD)% gate"
	@echo "  bdd               go test ./... -run TestFeatures -v (godog/Gherkin)"
	@echo "  arch-test         go test ./internal/architecture/... -v"
	@echo "  integration       go test -tags=integration ./... -race -count=1 (needs Docker; testcontainers)"
	@echo "  mutation-fast     gremlins unleash per package of MUTATION_FAST_PKGS — CI's blocking job"
	@echo "  mutation          gremlins unleash ./internal/domain — the weekly scheduled job's scope"
	@echo "  api-lint          Spectral lint on openapi.yaml, openapi-reports.yaml and asyncapi.yaml"
	@echo "  vuln              Known CVEs in the dependency graph and the Go stdlib"
	@echo "  prop           property tests (rapid) at 1000 checks per property"
	@echo "  fuzz-smoke     every Fuzz* target for $(FUZZTIME) each (CI prop-fuzz job; not in check)"
	@echo ""
	@echo "  chart-test        Helm chart render + Service selector tests (helm + PyYAML)"
	@echo "  contract          scripts/contract-test.sh — Schemathesis property-based"
	@echo "                    contract tests vs apis/openapi.yaml (boots the service on Postgres + Kafka:"
	@echo "                    export DATABASE_URL and KAFKA_BROKERS; needs 'st' on PATH)"
	@echo ""
	@echo "  check             FAST bundle: fmt-check vet build lint test"
	@echo "  check-all         check + coverage + arch-test + bdd — run this before pushing"

build:
	$(GO) build ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w .

fmt-check:
	@files=$$(gofmt -l .); \
	if [ -n "$$files" ]; then \
		echo "gofmt: the following files are not formatted:"; \
		echo "$$files" | sed 's/^/  /'; \
		echo "run 'make fmt' to fix them"; \
		exit 1; \
	fi; \
	echo "gofmt: clean"

lint:
	@if ! command -v $(GOLANGCI_LINT) >/dev/null 2>&1; then \
		echo "golangci-lint is not installed (or not on PATH)."; \
		echo "Install the exact version CI pins:"; \
		echo "  go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION)"; \
		exit 1; \
	fi
	$(GOLANGCI_LINT) run ./...

test:
	$(GO) test ./... -race

# The ONLY definition of the coverage scope and gate: CI's `test` job runs
# `make coverage` (gap 16d), and repo_lint R11 fails any workflow that runs
# `go test -coverpkg=...` itself, so the package set cannot drift again.
coverage:
	$(GO) test ./... -race -coverprofile=$(COVERAGE_OUT) -coverpkg=$(COVERAGE_PKGS)
	@COVERAGE=$$($(GO) tool cover -func=$(COVERAGE_OUT) | awk '/^total:/ {print $$3}' | tr -d '%'); \
	echo "Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: $(COVERAGE_PKGS))"; \
	if [ -n "$$GITHUB_STEP_SUMMARY" ]; then \
		echo "### Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: \`$(COVERAGE_PKGS)\`)" >> "$$GITHUB_STEP_SUMMARY"; \
	fi; \
	if awk -v c="$$COVERAGE" -v t="$(COVERAGE_THRESHOLD)" 'BEGIN { exit !(c < t) }'; then \
		echo "::error::coverage $${COVERAGE}% is below the $(COVERAGE_THRESHOLD)% gate"; \
		exit 1; \
	fi

bdd:
	$(GO) test ./... -run TestFeatures -v

arch-test:
	$(GO) test ./internal/architecture/... -v

# Requires a running Docker daemon: every integration test boots its own
# Postgres/Kafka via testcontainers (no DATABASE_URL, no compose service).
integration:
	$(GO) build -tags=integration ./...
	$(GO) vet -tags=integration ./...
	$(GO) test -tags=integration ./... -race -count=1

mutation-fast:
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@v0.6.0"; \
		exit 1; \
	fi
	@for p in $(MUTATION_FAST_PKGS); do \
		echo "== gremlins unleash $$p"; \
		gremlins unleash "$$p" --workers 1 --timeout-coefficient 30 || exit 1; \
	done

# The whole domain layer in one run: what the weekly `mutation` job in
# .github/workflows/scheduled.yml runs (see MUTATION.md).
mutation:
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@v0.6.0"; \
		exit 1; \
	fi
	gremlins unleash ./internal/domain --workers 1 --timeout-coefficient 30

api-lint:
	@if ! command -v spectral >/dev/null 2>&1; then \
		echo "spectral is not installed."; \
		echo "install it with:"; \
		echo "  npm install -g @stoplight/spectral-cli"; \
		exit 1; \
	fi
	spectral lint apis/openapi.yaml --ruleset .spectral.yaml --fail-severity=warn
	spectral lint apis/openapi-reports.yaml --ruleset .spectral.yaml --fail-severity=warn
	spectral lint apis/asyncapi.yaml --ruleset .spectral.asyncapi.yaml --fail-severity=warn

vuln:
	@if ! command -v govulncheck >/dev/null 2>&1; then \
		echo "govulncheck is not installed."; \
		echo "install it with:"; \
		echo "  go install golang.org/x/vuln/cmd/govulncheck@v1.10.0"; \
		exit 1; \
	fi
	govulncheck ./...

# Property-based contract tests against apis/openapi.yaml — mirrors the
# `contract` CI job. Not part of check/check-all (needs the Python
# `schemathesis==4.28.0` tooling on PATH, like CI installs, AND a real
# Postgres + Kafka: export DATABASE_URL and KAFKA_BROKERS, see the header of
# scripts/contract-test.sh); CI runs it against service containers.
contract:
	./scripts/contract-test.sh

# Helm chart render and Service selector tests — mirrors the `chart-tests`
# CI job. Needs helm and Python 3 with PyYAML on PATH.
chart-test:
	bash charts/process-path-management/tests/render_test.sh
	python3 charts/process-path-management/tests/test_service_selectors.py

# The declared process-path catalogue (catalogue/paths.json, ADR 0033).
# seed-catalogue applies it to a running service through the REST API
# (idempotent; SEED_ARGS=--dry-run previews). catalogue-test runs the seed's
# tests against a fake API, as the `guide-lint` CI job does.
.PHONY: seed-catalogue catalogue-test
BASE_URL ?= http://localhost:8080
seed-catalogue:
	python3 scripts/seed_catalogue.py --base-url $(BASE_URL) $(SEED_ARGS)

catalogue-test:
	python3 scripts/test_seed_catalogue.py

# The fast self-correction loop: run this after every change, before committing.
# --- property-based and fuzz tests (harness-template v4, fleet rule property-and-fuzz-testing) ---------
# Property tests use pgregory.net/rapid (`rapid.Check`, `rapid.T.Repeat`); fuzz tests are native Go `Fuzz*`.
# Both already run under `make test` (rapid at its default 100 checks, fuzz targets on their committed seed
# corpus), so these two targets only turn the volume up.
FUZZTIME ?= 10s
prop: ## property tests at 1000 checks per property (only the packages that import rapid)
	GO=$(GO) ./scripts/prop.sh 1000

fuzz-smoke: ## every Fuzz* target for $(FUZZTIME) each (the CI prop-fuzz job and the nightly run this)
	GO=$(GO) ./scripts/fuzz-smoke.sh $(FUZZTIME)

check: fmt-check vet build lint test

# The fuller gate a human runs before pushing.
check-all: check coverage arch-test bdd

# --- agent harness (harness-template v3) -----------------------------------
.PHONY: check-fast guide-lint harness-test
# Fast local gate used by the agent Stop hook: format, vet, fitness tests, and the tests of
# the packages changed vs HEAD. The full gate stays `make check` / `make check-all`.
check-fast: fmt-check vet arch-test
	@pkgs="$$(python3 scripts/harness/hook.py changed-pkgs)"; \
	if [ -n "$$pkgs" ]; then go test $$pkgs; else echo "check-fast: no changed Go packages"; fi

guide-lint: ## lint agent guides: skills load, references resolve, context budget
	python3 scripts/harness/guide_lint.py

harness-test: ## unit-test the agent hooks (pre/post/stop)
	python3 scripts/harness/test_hook.py
	python3 scripts/harness/test_red_issue.py
	python3 scripts/harness/test_contract_hooks.py
