package a2a

import (
	"errors"
	"strings"

	"github.com/claudioed/process-path-management/internal/application/errdesc"
)

// logReplacer strips CR and LF from a request-derived value (an error's text,
// the method, a client-chosen id) before it is logged, so the value cannot
// start a forged log line (CWE-117, CodeQL go/log-injection).
var logReplacer = strings.NewReplacer("\r", "", "\n", "")

// errText is an unexpected error as logged: Postgres error text can quote
// values, so only its SQLSTATE is kept.
func errText(err error) string {
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) {
		return "postgres error SQLSTATE " + pg.SQLState()
	}
	return logReplacer.Replace(errdesc.Safe(err))
}

// spanSkill bounds the client-chosen skill id to the offered ones.
func spanSkill(skill string) string {
	switch skill {
	case skillProcessPathCatalogue, skillProcessFlowCatalogue:
		return skill
	default:
		return "unknown"
	}
}
