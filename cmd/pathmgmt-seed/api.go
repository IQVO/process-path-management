package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	processPathsPath = "/process-paths"
	readyPath        = "/readyz"
	// requestTimeout bounds every call, like the operator script.
	requestTimeout = 10 * time.Second
	// readyInterval is the pause between two GET /readyz attempts.
	readyInterval = 2 * time.Second
	// maxBody caps what is read of an answer, for the log line only.
	maxBody = 1 << 20
)

// errNotReady is wrapped by waitReady once the budget is spent.
var errNotReady = errors.New("service not ready")

// api is a client of this release's OWN REST API (ADR 0044): the same
// GET/POST/PUT an operator's scripts/seed_catalogue.py runs. It is not a
// call to a sibling context.
type api struct {
	base         string
	client       *http.Client
	pollInterval time.Duration
}

// newAPI validates the base URL (an absolute http(s) URL; the chart sets the
// in-cluster Service) so a garbage SEED_BASE_URL fails before anything is
// dialled.
func newAPI(baseURL string) (*api, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%w: %q is not an absolute http(s) URL", errMissingBaseURL, baseURL)
	}
	return &api{
		base:         strings.TrimRight(u.String(), "/"),
		client:       &http.Client{Timeout: requestTimeout, Transport: otelhttp.NewTransport(http.DefaultTransport)},
		pollInterval: readyInterval,
	}, nil
}

// call returns the status and the raw body; err is a transport failure. The
// URL is the operator's SEED_BASE_URL plus a constant path, never input.
func (a *api) call(ctx context.Context, method, path string, body []byte, headers map[string]string) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.base+path, reader) // #nosec G704 -- a.base is the validated SEED_BASE_URL, path a constant
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := a.client.Do(req) // #nosec G704 -- see NewRequestWithContext above
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	return resp.StatusCode, raw, err
}

// getPath returns the stored path, nil when the service answers 404.
func (a *api) getPath(ctx context.Context, pathID string) (*Path, error) {
	path := processPathsPath + "/" + pathID
	status, raw, err := a.call(ctx, http.MethodGet, path, nil, nil)
	if err != nil {
		return nil, err
	}
	switch status {
	case http.StatusNotFound:
		return nil, nil
	case http.StatusOK:
		var stored Path
		if err := json.Unmarshal(raw, &stored); err != nil {
			return nil, fmt.Errorf("GET %s -> %d: not a process path: %w", path, status, err)
		}
		return &stored, nil
	default:
		return nil, fmt.Errorf("GET %s -> %d %s", path, status, snippet(raw))
	}
}

// create POSTs the entry as declared, under a key derived from it.
func (a *api) create(ctx context.Context, desired Entry, key string) (int, []byte, error) {
	body, err := json.Marshal(desired.Raw)
	if err != nil {
		return 0, nil, err
	}
	return a.call(ctx, http.MethodPost, processPathsPath, body, map[string]string{"Idempotency-Key": key})
}

// revise PUTs the revisable fields the entry declares, nothing else.
func (a *api) revise(ctx context.Context, desired Entry) (int, []byte, error) {
	body, err := reviseBody(desired)
	if err != nil {
		return 0, nil, err
	}
	return a.call(ctx, http.MethodPut, processPathsPath+"/"+desired.PathID, body, nil)
}

// waitReady polls GET /readyz until the service answers 200 and returns nil;
// once ctx is done it returns an error wrapping errNotReady that names the
// last answer.
func (a *api) waitReady(ctx context.Context, logger *slog.Logger) error {
	started := time.Now()
	last := "nothing"
	for attempt := 1; ; attempt++ {
		status, raw, err := a.call(ctx, http.MethodGet, readyPath, nil, nil)
		if err == nil && status == http.StatusOK {
			logger.InfoContext(ctx, "service ready", "attempts", attempt, "waited", time.Since(started).Round(time.Millisecond).String())
			return nil
		}
		if ctx.Err() == nil {
			last = describe(status, raw, err)
			// The first miss is worth a line; the rest would only repeat it.
			level := slog.LevelDebug
			if attempt == 1 {
				level = slog.LevelInfo
			}
			logger.Log(ctx, level, "service not ready yet, waiting", "attempt", attempt, "answer", last)
		}
		select {
		case <-ctx.Done():
		case <-time.After(a.pollInterval):
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%w after %s (GET %s last answered %s)", errNotReady,
				time.Since(started).Round(time.Millisecond), readyPath, last)
		}
	}
}

// describe renders one answer for a log line.
func describe(status int, raw []byte, err error) string {
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("%d %s", status, snippet(raw))
}

// snippet is what is logged of an upstream body: its problem type, else only
// its size, because a body can quote stored or submitted values.
func snippet(raw []byte) string {
	var problem struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(raw, &problem) == nil && problem.Type != "" {
		u, err := url.Parse(problem.Type)
		if err == nil {
			u.RawQuery, u.Fragment, u.User = "", "", nil
			return strings.Map(func(r rune) rune {
				if unicode.IsControl(r) {
					return -1
				}
				return r
			}, u.String())
		}
	}
	if len(raw) == 0 {
		return ""
	}
	return fmt.Sprintf("(%d byte body)", len(raw))
}

// revisableKeys are the fields PUT /process-paths/{pathId} may change; a
// declared entry sends each of them it declares, and nothing else.
var revisableKeys = []string{"matchPrefix", "requiredCapabilities", "cycleTimeP95", "eligibility", "intake"}

func reviseBody(desired Entry) ([]byte, error) {
	body := make(map[string]json.RawMessage, len(revisableKeys))
	for _, key := range revisableKeys {
		if raw, ok := desired.Raw[key]; ok {
			body[key] = raw
		}
	}
	return json.Marshal(body)
}

// idempotencyKey derives the Idempotency-Key of the POST for one declared
// entry: "seed-catalogue-<pathId>-<16 hex>", the hex being the first bytes of
// the SHA-256 over its sorted-key JSON. A function of the declaration only, so
// the same declaration always mints the same key.
func idempotencyKey(desired Entry) (string, error) {
	canonical, err := json.Marshal(desired.Raw) // map keys are sorted
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return "seed-catalogue-" + desired.PathID + "-" + hex.EncodeToString(sum[:8]), nil
}
