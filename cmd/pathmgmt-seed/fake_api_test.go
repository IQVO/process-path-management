package main

import (
	"bytes"
	"encoding/json"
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

// readyCallCount reports how many /readyz calls were answered so far.
//
// WRITER: the httptest handler goroutine serving GET /readyz (the closure in
// newFakeAPI), which does f.readyCalls++ under f.mu. When seed's wait budget
// expires the client abandons its last poll, but that handler goroutine still
// runs to completion and still increments the counter.
// READER: the test goroutine (seed_test.go), after seed has returned. A bare
// read of f.readyCalls from there races with that in-flight write -- the race
// detector flags it (CI integration job, 2026-11-30) -- so the read must take
// the same mutex the writer holds.
func (f *fakeAPI) readyCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.readyCalls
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
