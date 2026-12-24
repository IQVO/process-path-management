package main

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func catalogueJSON(entries ...string) []byte {
	return []byte(`{"paths":[` + strings.Join(entries, ",") + `]}`)
}

const relocateRaw = `{"pathId":"RELOCATE","matchPrefix":"relocate","direct":true,"requiredCapabilities":["relocate"],"cycleTimeP95":"2h","intake":["SLOT_RELOCATION"]}`
const pickRaw = `{"pathId":"PICK","matchPrefix":"pick","direct":true,"requiredCapabilities":["pick"],"cycleTimeP95":"2h","intake":["CUSTOMER_ORDER"]}`

func TestSeedCreatesAnAbsentEntryUnderAnIdempotencyKey(t *testing.T) {
	s := newSeedServer(t)
	if err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), time.Second); err != nil {
		t.Fatalf("seed: %v", err)
	}
	writes := s.recorded()
	if len(writes) != 1 || writes[0].method != http.MethodPost || writes[0].pathID != "RELOCATE" {
		t.Fatalf("writes = %+v", writes)
	}
	if !strings.HasPrefix(writes[0].detail, "seed-catalogue-RELOCATE-") {
		t.Fatalf("Idempotency-Key = %q", writes[0].detail)
	}
	if s.store["RELOCATE"].Status != "ACTIVE" {
		t.Fatal("the created path is not stored")
	}
	if !strings.Contains(s.logs.String(), `"RELOCATE: create -> 201"`) || !strings.Contains(s.logs.String(), "every entry converged") {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedWritesNothingWhenTheStoredPathIsIdentical(t *testing.T) {
	s := newSeedServer(t)
	relocate := relocateEntry(t)
	s.store["RELOCATE"] = *storedView(t, relocate, nil) // "2h" declared, "2h0m0s" stored
	if err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), time.Second); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if writes := s.recorded(); len(writes) != 0 {
		t.Fatalf("identical path wrote %+v", writes)
	}
	if !strings.Contains(s.logs.String(), `"RELOCATE: noop (identical)"`) {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedRevisesDriftWithTheDeclaredRevisableKeys(t *testing.T) {
	s := newSeedServer(t)
	relocate := relocateEntry(t)
	s.store["RELOCATE"] = *storedView(t, relocate, func(p *Path) { p.CycleTimeP95 = "3h0m0s"; p.Intake = []string{} })
	if err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), time.Second); err != nil {
		t.Fatalf("seed: %v", err)
	}
	writes := s.recorded()
	if len(writes) != 1 || writes[0].method != http.MethodPut {
		t.Fatalf("writes = %+v", writes)
	}
	if writes[0].detail != "cycleTimeP95,intake,matchPrefix,requiredCapabilities" {
		t.Fatalf("PUT keys = %q", writes[0].detail)
	}
	if got := s.store["RELOCATE"]; got.CycleTimeP95 != "2h" || len(got.Intake) != 1 {
		t.Fatalf("stored = %+v", got)
	}
	if !strings.Contains(s.logs.String(), `"RELOCATE: revise -> 200"`) {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedRefusesImmutableDriftAndFails(t *testing.T) {
	s := newSeedServer(t)
	relocate := relocateEntry(t)
	s.store["RELOCATE"] = *storedView(t, relocate, func(p *Path) { p.Direct = boolPtr(false) })
	err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), time.Second)
	if !errors.Is(err, errNotConverged) {
		t.Fatalf("seed error = %v, want errNotConverged", err)
	}
	if writes := s.recorded(); len(writes) != 0 {
		t.Fatalf("immutable drift wrote %+v", writes)
	}
	if !strings.Contains(s.logs.String(), "immutable fields differ") || !strings.Contains(s.logs.String(), `"seed-catalogue: 1 entry not converged"`) {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedNeverResurrectsADeactivatedPath(t *testing.T) {
	s := newSeedServer(t)
	relocate := relocateEntry(t)
	s.store["RELOCATE"] = *storedView(t, relocate, func(p *Path) { p.Status = "DEACTIVATED" })
	err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), time.Second)
	if !errors.Is(err, errNotConverged) || len(s.recorded()) != 0 {
		t.Fatalf("a deactivated path was written: err=%v writes=%+v", err, s.recorded())
	}
	if !strings.Contains(s.logs.String(), "is DEACTIVATED") {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedReportsEveryEntryBeforeFailing(t *testing.T) {
	s := newSeedServer(t)
	pick := mustEntry(t, pickRaw)
	s.store["PICK"] = *storedView(t, pick, func(p *Path) { p.Status = "DEACTIVATED" })
	err := seed(context.Background(), s.client, catalogueJSON(pickRaw, relocateRaw), time.Second)
	if !errors.Is(err, errNotConverged) {
		t.Fatalf("seed error = %v", err)
	}
	// The entry after the failing one is still converged.
	if writes := s.recorded(); len(writes) != 1 || writes[0].pathID != "RELOCATE" {
		t.Fatalf("writes = %+v", writes)
	}
	if !strings.Contains(s.logs.String(), `"PICK: error (is DEACTIVATED`) {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedReportsAFailingGet(t *testing.T) {
	s := newSeedServer(t)
	s.getStatus = http.StatusInternalServerError
	err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), time.Second)
	if !errors.Is(err, errNotConverged) || len(s.recorded()) != 0 {
		t.Fatalf("a failing GET wrote: err=%v writes=%+v", err, s.recorded())
	}
	if !strings.Contains(s.logs.String(), "GET /process-paths/RELOCATE -> 500") {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedWaitsForReadyz(t *testing.T) {
	s := newSeedServer(t)
	s.readyAfter = 2 // the api pod is still booting
	if err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), time.Second); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if s.readyCallCount() != 3 || len(s.recorded()) != 1 {
		t.Fatalf("ready calls = %d, writes = %+v", s.readyCallCount(), len(s.recorded()))
	}
	if !strings.Contains(s.logs.String(), `"service ready"`) || !strings.Contains(s.logs.String(), `"service not ready yet, waiting"`) {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedFailsWhenTheServiceNeverBecomesReady(t *testing.T) {
	s := newSeedServer(t)
	s.readyAfter = 1 << 30
	started := time.Now()
	// The budget has to leave room for at least two answered polls (asserted
	// below) even on a loaded runner under -race, where one round trip can
	// take tens of milliseconds; 40ms was too tight for that. 300ms still
	// sits far below the 2s bound asserted below.
	err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), 300*time.Millisecond)
	if !errors.Is(err, errNotReady) {
		t.Fatalf("seed error = %v, want errNotReady", err)
	}
	if time.Since(started) > 2*time.Second {
		t.Fatal("the ready wait was not bounded by its budget")
	}
	// readyCalls is written by the /readyz handler goroutine under the fake's
	// mutex, and the handler of the last poll can still be running when the
	// budget expires: read it through the mutex (readyCallCount), never bare.
	if len(s.recorded()) != 0 || s.readyCallCount() < 2 {
		t.Fatalf("writes = %+v after %d ready calls", s.recorded(), s.readyCallCount())
	}
	if !strings.Contains(err.Error(), "/readyz") || !strings.Contains(err.Error(), "503") {
		t.Fatalf("the timeout error does not name the last answer: %v", err)
	}
}

func TestRunRequiresTheBaseURL(t *testing.T) {
	t.Setenv("SEED_BASE_URL", "")
	if err := run(context.Background()); !errors.Is(err, errMissingBaseURL) {
		t.Fatalf("run without SEED_BASE_URL = %v", err)
	}
	t.Setenv("SEED_BASE_URL", "  ")
	if err := run(context.Background()); !errors.Is(err, errMissingBaseURL) {
		t.Fatalf("run with a blank SEED_BASE_URL = %v", err)
	}
	t.Setenv("SEED_BASE_URL", "process-path-management:80")
	if err := run(context.Background()); !errors.Is(err, errMissingBaseURL) {
		t.Fatalf("run with a SEED_BASE_URL without a scheme = %v", err)
	}
}

func TestRunSeedsTheEmbeddedCatalogueIdempotently(t *testing.T) {
	s := newSeedServer(t)
	t.Setenv("SEED_BASE_URL", s.server.URL)
	if err := run(context.Background()); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if writes := s.recorded(); len(writes) != 10 || len(s.store) != 10 {
		t.Fatalf("first run: %d writes, %d stored paths", len(writes), len(s.store))
	}
	for _, id := range []string{"REPLENISH", "DISPATCH"} {
		if _, ok := s.store[id]; !ok {
			t.Fatalf("%s was not defined by the embedded catalogue", id)
		}
	}
	// Second run: the store now answers the GET shape with the service's
	// duration formatting, so everything is identical and nothing is written.
	asStored := map[string]string{"2h": "2h0m0s", "1h": "1h0m0s", "1h30m": "1h30m0s"}
	for id, p := range s.store {
		p.CycleTimeP95 = asStored[p.CycleTimeP95]
		s.store[id] = p
	}
	if err := run(context.Background()); err != nil {
		t.Fatalf("second run: %v", err)
	}
	if writes := s.recorded(); len(writes) != 10 {
		t.Fatalf("second run wrote again: %d writes", len(writes)-10)
	}
}
