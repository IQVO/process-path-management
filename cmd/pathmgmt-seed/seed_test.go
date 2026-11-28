package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// write is one mutating call the fake API received.
type write struct {
	method, pathID, detail string // detail: the Idempotency-Key (POST) or the sorted body keys (PUT)
}

// fakeAPI stands in for the service over real HTTP, like the Python seed's
// tests: an in-memory store of the GET shape, a record of every write, and
// switches for /readyz and a failing GET.
type fakeAPI struct {
	mu          sync.Mutex
	store       map[string]Path
	writes      []write
	readyStatus int // answered by the first readyAfter /readyz calls (1<<30 = never ready)
	readyAfter  int
	readyCalls  int
	getStatus   int // when non-zero, every GET /process-paths/{id} answers it
	server      *httptest.Server
}

func newFakeAPI() *fakeAPI {
	f := &fakeAPI{store: map[string]Path{}, readyStatus: http.StatusServiceUnavailable}
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.readyCalls++
		if f.readyCalls <= f.readyAfter {
			w.WriteHeader(f.readyStatus)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/process-paths", f.handlePost)
	mux.HandleFunc("/process-paths/", f.handlePath)
	f.server = httptest.NewServer(mux)
	return f
}

func (f *fakeAPI) handlePost(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var p Path
	if err := json.Unmarshal(raw, &p); err != nil || p.PathID == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	p.Status = "ACTIVE"
	f.store[p.PathID] = p
	f.writes = append(f.writes, write{http.MethodPost, p.PathID, r.Header.Get("Idempotency-Key")})
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(p)
}

func (f *fakeAPI) handlePath(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/process-paths/")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getStatus != 0 {
		w.WriteHeader(f.getStatus)
		_, _ = w.Write([]byte(`{"title":"storage failure"}`))
		return
	}
	stored, ok := f.store[id]
	if r.Method == http.MethodGet {
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(stored)
		return
	}
	var body map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	keys := make([]string, 0, len(body))
	for k := range body {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	_ = json.Unmarshal(body["cycleTimeP95"], &stored.CycleTimeP95)
	_ = json.Unmarshal(body["intake"], &stored.Intake)
	f.store[id] = stored
	f.writes = append(f.writes, write{http.MethodPut, id, strings.Join(keys, ",")})
	_ = json.NewEncoder(w).Encode(stored)
}

func (f *fakeAPI) recorded() []write {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]write(nil), f.writes...)
}

type seedServer struct {
	*fakeAPI
	client *api
	logs   *bytes.Buffer
}

func newSeedServer(t *testing.T) seedServer {
	t.Helper()
	f := newFakeAPI()
	t.Cleanup(f.server.Close)
	client, err := newAPI(f.server.URL)
	if err != nil {
		t.Fatalf("newAPI: %v", err)
	}
	client.pollInterval = 5 * time.Millisecond
	logs := &bytes.Buffer{}
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, nil)))
	return seedServer{fakeAPI: f, client: client, logs: logs}
}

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
	if s.readyCalls != 3 || len(s.recorded()) != 1 {
		t.Fatalf("ready calls = %d, writes = %+v", s.readyCalls, len(s.recorded()))
	}
	if !strings.Contains(s.logs.String(), `"service ready"`) || !strings.Contains(s.logs.String(), `"service not ready yet, waiting"`) {
		t.Fatalf("logs: %s", s.logs)
	}
}

func TestSeedFailsWhenTheServiceNeverBecomesReady(t *testing.T) {
	s := newSeedServer(t)
	s.readyAfter = 1 << 30
	started := time.Now()
	err := seed(context.Background(), s.client, catalogueJSON(relocateRaw), 40*time.Millisecond)
	if !errors.Is(err, errNotReady) {
		t.Fatalf("seed error = %v, want errNotReady", err)
	}
	if time.Since(started) > 2*time.Second {
		t.Fatal("the ready wait was not bounded by its budget")
	}
	if len(s.recorded()) != 0 || s.readyCalls < 2 {
		t.Fatalf("writes = %+v after %d ready calls", s.recorded(), s.readyCalls)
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
