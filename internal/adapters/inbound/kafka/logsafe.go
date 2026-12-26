package kafka

import (
	"errors"
	"strings"

	"github.com/claudioed/process-path-management/internal/application/errdesc"

	"github.com/claudioed/process-path-management/internal/adapters/kafka/cloudevents"
)

// errReason is what logs and spans say about a consume failure. Decode and
// Postgres error texts can quote message content, so they are replaced by
// their class, in logs, spans and the x-dlq-error header alike.
func errReason(err error) string {
	if errors.Is(err, cloudevents.ErrNotCloudEvent) {
		return cloudevents.ErrNotCloudEvent.Error()
	}
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) {
		return "postgres error SQLSTATE " + pg.SQLState()
	}
	return sanitizeErr(err)
}

// Event-derived values (CloudEvent ids, types, subjects, payload fields, decode
// and use-case errors) are external input: strip CR and LF before they reach a
// log attribute so a crafted event cannot forge a log line.

// sanitizeLog strips CR and LF from s before it is logged.
func sanitizeLog(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "\r", ""), "\n", "")
}

// sanitizeErr is sanitizeLog for an error's text ("" for a nil error).
func sanitizeErr(err error) string {
	if err == nil {
		return ""
	}
	return sanitizeLog(errdesc.Safe(err))
}
