package main

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Path is one catalogue entry and the shape GET /process-paths/{pathId}
// answers, limited to the fields the converge decisions read. Pointer and
// slice fields keep "absent" and "empty" apart exactly where
// scripts/seed_catalogue.py tells them apart (intake must be declared, [] or
// not; an absent eligibility equals {}).
type Path struct {
	PathID                  string       `json:"pathId"`
	MatchPrefix             string       `json:"matchPrefix"`
	Direct                  *bool        `json:"direct"`
	RequiredCapabilities    []string     `json:"requiredCapabilities"`
	DestinationLocationRole *string      `json:"destinationLocationRole"`
	CycleTimeP95            string       `json:"cycleTimeP95"`
	Eligibility             *Eligibility `json:"eligibility"`
	Intake                  []string     `json:"intake"`
	Status                  string       `json:"status"`
}

// Eligibility is the path's eligibility as stored.
type Eligibility struct {
	MaxUnitsPerLine           *int64   `json:"maxUnitsPerLine"`
	RequiredProductAttributes []string `json:"requiredProductAttributes"`
	ExcludedProductAttributes []string `json:"excludedProductAttributes"`
	NonSortable               bool     `json:"nonSortable"`
}

// Entry is one DECLARED catalogue entry: its decoded fields for the decisions
// plus the raw object it was declared as, which is what goes on the wire. POST
// sends the whole entry as declared; PUT sends only the revisable keys the
// entry declares (an undeclared eligibility is not sent: absent on PUT is the
// permissive default).
type Entry struct {
	Path
	Raw map[string]json.RawMessage
}

// load decodes and validates the declared catalogue. An entry missing
// pathId, matchPrefix, requiredCapabilities or cycleTimeP95, or not declaring
// an intake array (ADR 0034: [] included), is refused before anything is
// dialled.
func load(data []byte) ([]Entry, error) {
	var doc struct {
		Paths []json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("not a catalogue document: %w", err)
	}
	entries := make([]Entry, 0, len(doc.Paths))
	for _, raw := range doc.Paths {
		var e Entry
		if err := json.Unmarshal(raw, &e.Path); err != nil {
			return nil, fmt.Errorf("entry %q: %w", e.PathID, err)
		}
		if err := json.Unmarshal(raw, &e.Raw); err != nil {
			return nil, fmt.Errorf("entry %q: %w", e.PathID, err)
		}
		if err := e.validate(); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func (e Entry) validate() error {
	var missing []string
	for _, field := range []struct {
		name, value string
	}{
		{"pathId", e.PathID},
		{"matchPrefix", e.MatchPrefix},
		{"cycleTimeP95", e.CycleTimeP95},
	} {
		if field.value == "" {
			missing = append(missing, field.name)
		}
	}
	if len(e.RequiredCapabilities) == 0 {
		missing = append(missing, "requiredCapabilities")
	}
	if len(missing) > 0 {
		return fmt.Errorf("entry %q is missing %s", e.PathID, strings.Join(missing, ", "))
	}
	if e.Intake == nil {
		return fmt.Errorf("entry %q must declare an intake array (ADR 0034)", e.PathID)
	}
	return nil
}

type action string

const (
	actionCreate action = "create"
	actionNoop   action = "noop"
	actionRevise action = "revise"
	actionError  action = "error"
)

// plan is the converge decision for one declared entry given the stored path
// (nil when the service answered 404):
//
//	absent                                         create
//	present, DEACTIVATED                           error (never resurrected)
//	present, direct/destinationLocationRole differ error (immutable)
//	present, identical                             noop
//	present, a revisable field differs             revise
func plan(desired Entry, stored *Path) (action, string) {
	if stored == nil {
		return actionCreate, "absent"
	}
	if stored.Status == "DEACTIVATED" {
		return actionError, "is DEACTIVATED: a deactivated id is never resurrected, declare a new pathId"
	}
	if immutableView(*stored) != immutableView(desired.Path) {
		return actionError, fmt.Sprintf("immutable fields differ (stored direct/destinationLocationRole=%s, declared %s): declare a new pathId",
			immutableView(*stored), immutableView(desired.Path))
	}
	if revisableView(*stored) == revisableView(desired.Path) {
		return actionNoop, "identical"
	}
	return actionRevise, fmt.Sprintf("stored %s -> declared %s", revisableView(*stored), revisableView(desired.Path))
}

type immutable struct {
	direct bool
	role   string
}

func (v immutable) String() string {
	return fmt.Sprintf("(direct=%t, destinationLocationRole=%q)", v.direct, v.role)
}

func immutableView(p Path) immutable {
	v := immutable{}
	if p.Direct != nil {
		v.direct = *p.Direct
	}
	if p.DestinationLocationRole != nil {
		v.role = *p.DestinationLocationRole
	}
	return v
}

type eligibilityView struct {
	hasMaxUnits bool
	maxUnits    int64
	required    string
	excluded    string
	nonSortable bool
}

type revisable struct {
	matchPrefix  string
	capabilities string
	cycleKnown   bool
	cycleSeconds float64
	eligibility  eligibilityView
	intake       string
}

func (v revisable) String() string {
	return fmt.Sprintf("(matchPrefix=%q requiredCapabilities=%s cycleTimeP95=%s eligibility=%s intake=%s)",
		v.matchPrefix, v.capabilities, v.cycle(), v.eligibility, v.intake)
}

func (v revisable) cycle() string {
	if !v.cycleKnown {
		return "?"
	}
	return strconv.FormatFloat(v.cycleSeconds, 'f', -1, 64) + "s"
}

func (v eligibilityView) String() string {
	max := "none"
	if v.hasMaxUnits {
		max = strconv.FormatInt(v.maxUnits, 10)
	}
	return fmt.Sprintf("(maxUnitsPerLine=%s requiredProductAttributes=%s excludedProductAttributes=%s nonSortable=%t)",
		max, v.required, v.excluded, v.nonSortable)
}

func revisableView(p Path) revisable {
	v := revisable{
		matchPrefix:  p.MatchPrefix,
		capabilities: join(p.RequiredCapabilities),
		eligibility:  eligibilityViewOf(p.Eligibility),
	}
	v.cycleSeconds, v.cycleKnown = goDurationSeconds(p.CycleTimeP95)
	v.intake = join(sortedCopy(p.Intake)) // the intake is a set (ADR 0034)
	return v
}

func eligibilityViewOf(e *Eligibility) eligibilityView {
	if e == nil {
		return eligibilityView{}
	}
	v := eligibilityView{
		required:    join(e.RequiredProductAttributes),
		excluded:    join(e.ExcludedProductAttributes),
		nonSortable: e.NonSortable,
	}
	if e.MaxUnitsPerLine != nil {
		v.hasMaxUnits, v.maxUnits = true, *e.MaxUnitsPerLine
	}
	return v
}

// join renders an ordered list as a comparable key (nil and [] are the same).
func join(values []string) string {
	return strings.Join(values, "\x00")
}

func sortedCopy(values []string) []string {
	out := append([]string(nil), values...)
	sort.Strings(out)
	return out
}

var (
	durationPart  = regexp.MustCompile(`(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)`)
	durationUnits = map[string]float64{"ns": 1e-9, "us": 1e-6, "µs": 1e-6, "ms": 1e-3, "s": 1, "m": 60, "h": 3600}
)

// goDurationSeconds is the length in seconds of a Go duration string ("2h",
// "2h0m0s", "90m"); ok is false when text is not one. The service stores
// "2h" as "2h0m0s", so the comparison is on the parsed value, never on the
// text.
func goDurationSeconds(text string) (seconds float64, ok bool) {
	text = strings.TrimSpace(text)
	if text == "" {
		return 0, false
	}
	pos := 0
	for _, m := range durationPart.FindAllStringSubmatchIndex(text, -1) {
		if m[0] != pos {
			return 0, false
		}
		n, err := strconv.ParseFloat(text[m[2]:m[3]], 64)
		if err != nil {
			return 0, false
		}
		seconds += n * durationUnits[text[m[4]:m[5]]]
		pos = m[1]
	}
	return seconds, pos == len(text)
}
