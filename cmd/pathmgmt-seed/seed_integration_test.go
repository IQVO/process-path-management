//go:build integration

package main

// The seed against the REAL service (ADR 0044). Expectations come from the
// declared catalogue (catalogue.Paths(), ADR 0033/0034) and from the decision
// table ADR 0044 documents: absent -> POST, identical -> nothing (no
// ProcessPathUpdated), a revisable field differs -> PUT, immutable
// (direct/destinationLocationRole) differs or DEACTIVATED -> reported, exit
// 1, every entry still attempted. REST semantics: apis/openapi.yaml.

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/claudioed/process-path-management/catalogue"
)

// declaredEntries decodes catalogue.Paths() generically, one object per entry.
func declaredEntries(t *testing.T) []map[string]any {
	t.Helper()
	var doc struct {
		Paths []map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(catalogue.Paths(), &doc); err != nil || len(doc.Paths) == 0 {
		t.Fatalf("declared catalogue: %d entries, err %v", len(doc.Paths), err)
	}
	return doc.Paths
}

// seedRun is the real run(ctx) pointed at the service through SEED_BASE_URL.
func seedRun(t *testing.T, svc *realService) error {
	t.Helper()
	t.Setenv("SEED_BASE_URL", svc.base)
	t.Setenv("LOG_LEVEL", "warn")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	return run(ctx)
}

func getStored(t *testing.T, svc *realService, pathID string) map[string]any {
	t.Helper()
	var stored map[string]any
	if err := json.Unmarshal(svc.call("GET", "/process-paths/"+pathID, nil, 200), &stored); err != nil {
		t.Fatalf("GET %s: %v", pathID, err)
	}
	return stored
}

// sortedStrings reads a JSON array of strings in canonical order (the intake
// is a set, ADR 0034).
func sortedStrings(v any) []string {
	out := []string{}
	items, _ := v.([]any)
	for _, i := range items {
		out = append(out, i.(string))
	}
	sort.Strings(out)
	return out
}

// requireConverged asserts the service holds the declared entry as declared.
func requireConverged(t *testing.T, svc *realService, want map[string]any) {
	t.Helper()
	id := want["pathId"].(string)
	got := getStored(t, svc, id)
	if got["status"] != "ACTIVE" || got["matchPrefix"] != want["matchPrefix"] || got["direct"] != want["direct"] {
		t.Fatalf("%s: stored %v, declared %v", id, got, want)
	}
	if !reflect.DeepEqual(got["requiredCapabilities"], want["requiredCapabilities"]) {
		t.Fatalf("%s: requiredCapabilities %v, declared %v", id, got["requiredCapabilities"], want["requiredCapabilities"])
	}
	// The service stores "2h" as "2h0m0s": compare durations, never text.
	gotCycle, err1 := time.ParseDuration(got["cycleTimeP95"].(string))
	wantCycle, err2 := time.ParseDuration(want["cycleTimeP95"].(string))
	if err1 != nil || err2 != nil || gotCycle != wantCycle {
		t.Fatalf("%s: cycleTimeP95 %v, declared %v", id, got["cycleTimeP95"], want["cycleTimeP95"])
	}
	if !reflect.DeepEqual(sortedStrings(got["intake"]), sortedStrings(want["intake"])) {
		t.Fatalf("%s: intake %v, declared %v", id, got["intake"], want["intake"])
	}
	wantRole, _ := want["destinationLocationRole"].(string)
	if gotRole, _ := got["destinationLocationRole"].(string); gotRole != wantRole {
		t.Fatalf("%s: destinationLocationRole %q, declared %q", id, gotRole, wantRole)
	}
	// An undeclared eligibility is the permissive default {}.
	wantElig, _ := want["eligibility"].(map[string]any)
	gotElig, _ := got["eligibility"].(map[string]any)
	for k, v := range wantElig {
		if !reflect.DeepEqual(gotElig[k], v) {
			t.Fatalf("%s: eligibility.%s %v, declared %v", id, k, gotElig[k], v)
		}
	}
	if wantElig == nil && len(gotElig) != 0 {
		t.Fatalf("%s: eligibility %v, declared none", id, gotElig)
	}
}

// listAllIDs reads GET /process-paths?all=true (Active and Deactivated).
func listAllIDs(t *testing.T, svc *realService) []string {
	t.Helper()
	var page struct {
		Items []struct {
			PathID string `json:"pathId"`
		} `json:"items"`
		NextCursor string `json:"nextCursor"`
	}
	if err := json.Unmarshal(svc.call("GET", "/process-paths?all=true&limit=500", nil, 200), &page); err != nil {
		t.Fatal(err)
	}
	if page.NextCursor != "" {
		t.Fatalf("catalogue spans more than one page of 500: %q", page.NextCursor)
	}
	ids := []string{}
	for _, i := range page.Items {
		ids = append(ids, i.PathID)
	}
	sort.Strings(ids)
	return ids
}

func declaredIDs(declared []map[string]any) []string {
	ids := []string{}
	for _, e := range declared {
		ids = append(ids, e["pathId"].(string))
	}
	sort.Strings(ids)
	return ids
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// A fresh cluster has no path (the migrations insert no rows): the first run
// defines every declared entry, exactly as declared (ADR 0044 decision 1).
func TestRealServiceDefinesTheWholeDeclaredCatalogueOnAFreshService(t *testing.T) {
	svc := startRealService(t)
	declared := declaredEntries(t)
	if got := listAllIDs(t, svc); len(got) != 0 {
		t.Fatalf("a fresh service already holds %v", got)
	}
	if err := seedRun(t, svc); err != nil {
		t.Fatalf("seed run: %v\n%s", err, svc.output)
	}
	if got, want := listAllIDs(t, svc), declaredIDs(declared); !reflect.DeepEqual(got, want) {
		t.Fatalf("service holds %v, declared %v", got, want)
	}
	for _, entry := range declared {
		requireConverged(t, svc, entry)
	}
	if svc.outboxRows() == 0 {
		t.Fatal("the definitions did not go through the use case and its outbox (ADR 0044)")
	}
}

// Identical -> nothing: a second run writes nothing (no spurious
// ProcessPathUpdated, ADR 0044), duplicates nothing and exits 0.
func TestRealServiceIsIdempotentOnASecondRun(t *testing.T) {
	svc := startRealService(t)
	declared := declaredEntries(t)
	if err := seedRun(t, svc); err != nil {
		t.Fatalf("first run: %v\n%s", err, svc.output)
	}
	outboxAfterFirst := svc.outboxRows()
	if err := seedRun(t, svc); err != nil {
		t.Fatalf("second run: %v\n%s", err, svc.output)
	}
	if got := svc.outboxRows(); got != outboxAfterFirst {
		t.Fatalf("second run enqueued %d outbox rows, want 0", got-outboxAfterFirst)
	}
	if got, want := listAllIDs(t, svc), declaredIDs(declared); !reflect.DeepEqual(got, want) {
		t.Fatalf("after the second run the service holds %v, declared %v", got, want)
	}
	for _, entry := range declared {
		requireConverged(t, svc, entry)
	}
}

// A revisable field that differs -> PUT: drift made through the API is
// converged back, writing for the drifted entry only.
func TestRealServiceConvergesRevisableDriftBackToTheDeclaration(t *testing.T) {
	svc := startRealService(t)
	if err := seedRun(t, svc); err != nil {
		t.Fatalf("first run: %v\n%s", err, svc.output)
	}
	before := svc.outboxRows()
	drift := map[string]any{"matchPrefix": "replenish-drift", "requiredCapabilities": []string{"replenish", "extra"}, "cycleTimeP95": "3h", "intake": []string{}}
	svc.call("PUT", "/process-paths/REPLENISH", mustJSON(t, drift), 200)
	if got := getStored(t, svc, "REPLENISH"); got["matchPrefix"] != "replenish-drift" {
		t.Fatalf("the drift was not applied: %v", got)
	}
	oneRevision := svc.outboxRows() - before
	if oneRevision == 0 {
		t.Fatal("a revision enqueued nothing")
	}
	if err := seedRun(t, svc); err != nil {
		t.Fatalf("run after drift: %v\n%s", err, svc.output)
	}
	for _, entry := range declaredEntries(t) {
		requireConverged(t, svc, entry)
	}
	// Exactly one more revision, through the same use case and outbox.
	if got := svc.outboxRows() - before; got != 2*oneRevision {
		t.Fatalf("outbox grew by %d after drift+seed, want %d (one revision each)", got, 2*oneRevision)
	}
}

// Immutable fields (direct/destinationLocationRole) differ -> reported, exit
// 1, nothing written for it, and every other entry is still converged.
func TestRealServiceRefusesImmutableDriftButConvergesTheRest(t *testing.T) {
	svc := startRealService(t)
	stale := map[string]any{"pathId": "CROSS_DOCK", "matchPrefix": "cross-dock", "direct": true, "requiredCapabilities": []string{"dispatch"},
		"destinationLocationRole": "Drop", "cycleTimeP95": "1h", "intake": []string{}}
	// POST requires a caller-supplied Idempotency-Key (apis/openapi.yaml).
	if status, raw := svc.try("POST", "/process-paths", mustJSON(t, stale), map[string]string{"Idempotency-Key": "stale-cross-dock"}); status != 201 {
		t.Fatalf("POST /process-paths = %d %s, want 201", status, raw)
	}
	err := seedRun(t, svc)
	if !errors.Is(err, errNotConverged) {
		t.Fatalf("run = %v, want errNotConverged\n%s", err, svc.output)
	}
	if got := getStored(t, svc, "CROSS_DOCK"); got["destinationLocationRole"] != "Drop" {
		t.Fatalf("an immutable field was rewritten: %v", got)
	}
	for _, entry := range declaredEntries(t) {
		if entry["pathId"] != "CROSS_DOCK" {
			requireConverged(t, svc, entry)
		}
	}
}

// DEACTIVATED -> reported, exit 1: a deactivated id is never resurrected.
func TestRealServiceNeverResurrectsADeactivatedPath(t *testing.T) {
	svc := startRealService(t)
	if err := seedRun(t, svc); err != nil {
		t.Fatalf("first run: %v\n%s", err, svc.output)
	}
	svc.call("DELETE", "/process-paths/PACK", nil, 204)
	before := svc.outboxRows()
	if err := seedRun(t, svc); !errors.Is(err, errNotConverged) {
		t.Fatalf("run = %v, want errNotConverged\n%s", err, svc.output)
	}
	if got := getStored(t, svc, "PACK"); got["status"] != "DEACTIVATED" {
		t.Fatalf("PACK status = %v, want it left DEACTIVATED", got["status"])
	}
	if got := svc.outboxRows(); got != before {
		t.Fatalf("the refused run enqueued %d outbox rows, want 0", got-before)
	}
}

// SEED_BASE_URL is mandatory: nothing is dialled without it.
func TestRealServiceRunWithoutSeedBaseURLNamesTheVariable(t *testing.T) {
	t.Setenv("SEED_BASE_URL", "")
	err := run(context.Background())
	if !errors.Is(err, errMissingBaseURL) {
		t.Fatalf("run = %v, want errMissingBaseURL", err)
	}
}

// A service that never answers /readyz fails the seed within its wait budget
// (seed() exposes the budget; run() fixes it at 120 s, so it is not waited
// out here) with the readiness error, having written nothing.
func TestRealServiceFailsWithinTheBudgetWhenTheServiceIsUnreachable(t *testing.T) {
	client, err := newAPI("http://" + freeAddr(t)) // reserved, then closed: nothing listens
	if err != nil {
		t.Fatal(err)
	}
	client.pollInterval = 50 * time.Millisecond
	started := time.Now()
	err = seed(context.Background(), client, catalogue.Paths(), time.Second)
	if !errors.Is(err, errNotReady) {
		t.Fatalf("seed = %v, want errNotReady", err)
	}
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("the wait took %s, not bounded by its 1s budget", elapsed)
	}
}
