package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

// seedWaitBudget bounds the GET /readyz wait: the api Deployment of the same
// release is still booting when the hook Job starts.
const seedWaitBudget = 120 * time.Second

// errNotConverged is returned when at least one declared entry was not
// converged (every entry is still attempted and reported, like the script).
var errNotConverged = errors.New("entries not converged")

// seed waits for the service at client and converges the declared catalogue
// against it. It returns nil only when every entry is converged.
func seed(ctx context.Context, client *api, declared []byte, waitBudget time.Duration) error {
	entries, err := load(declared)
	if err != nil {
		return fmt.Errorf("declared catalogue: %w", err)
	}
	slog.InfoContext(ctx, "pathmgmt-seed starting", "base_url", client.base, "entries", len(entries), "ready_budget", waitBudget.String())

	waitCtx, cancel := context.WithTimeout(ctx, waitBudget)
	defer cancel()
	if err := client.waitReady(waitCtx, slog.Default()); err != nil {
		return err
	}

	failures := 0
	for _, desired := range entries {
		ok, line := applyEntry(ctx, client, desired)
		// #nosec G706 -- the JSON handler encodes the message, so a newline in a server answer cannot forge a log line.
		if ok {
			slog.InfoContext(ctx, line, "pathId", desired.PathID)
		} else {
			slog.ErrorContext(ctx, line, "pathId", desired.PathID)
			failures++
		}
	}
	if failures > 0 {
		slog.ErrorContext(ctx, fmt.Sprintf("seed-catalogue: %d %s not converged", failures, plural(failures, "entry", "entries")), "failures", failures)
		return fmt.Errorf("%w: %d", errNotConverged, failures)
	}
	slog.InfoContext(ctx, "seed-catalogue: every entry converged", "entries", len(entries))
	return nil
}

// applyEntry converges one declared entry and returns whether it did, with
// the line that says what happened. Transport failures never stop the loop.
func applyEntry(ctx context.Context, client *api, desired Entry) (bool, string) {
	stored, err := client.getPath(ctx, desired.PathID)
	if err != nil {
		return false, fmt.Sprintf("%s: %v", desired.PathID, err)
	}
	act, detail := plan(desired, stored)
	switch act {
	case actionNoop:
		return true, fmt.Sprintf("%s: noop (%s)", desired.PathID, detail)
	case actionError:
		return false, fmt.Sprintf("%s: error (%s)", desired.PathID, detail)
	case actionCreate:
		return client.reportCreate(ctx, desired, act)
	default:
		return client.reportRevise(ctx, desired, act)
	}
}

// reportCreate POSTs the entry; created only on 201.
func (a *api) reportCreate(ctx context.Context, desired Entry, act action) (bool, string) {
	key, err := idempotencyKey(desired)
	if err != nil {
		return false, fmt.Sprintf("%s: %v", desired.PathID, err)
	}
	status, raw, err := a.create(ctx, desired, key)
	return report(desired.PathID, act, http.StatusCreated, status, raw, err)
}

// reportRevise PUTs the entry; revised only on 200.
func (a *api) reportRevise(ctx context.Context, desired Entry, act action) (bool, string) {
	status, raw, err := a.revise(ctx, desired)
	return report(desired.PathID, act, http.StatusOK, status, raw, err)
}

// report is the outcome line of a write: "<pathId>: <action> -> <status>",
// plus the answer when it is not the wanted one.
func report(pathID string, act action, want, status int, raw []byte, err error) (bool, string) {
	if err != nil {
		return false, fmt.Sprintf("%s: %v", pathID, err)
	}
	if status == want {
		return true, fmt.Sprintf("%s: %s -> %d", pathID, act, status)
	}
	return false, fmt.Sprintf("%s: %s -> %d %s", pathID, act, status, snippet(raw))
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
