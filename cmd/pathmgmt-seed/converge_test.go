package main

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/claudioed/process-path-management/catalogue"
)

func boolPtr(b bool) *bool { return &b }

func mustEntry(t *testing.T, raw string) Entry {
	t.Helper()
	entries, err := load([]byte(`{"paths":[` + raw + `]}`))
	if err != nil {
		t.Fatalf("load(%s): %v", raw, err)
	}
	return entries[0]
}

func relocateEntry(t *testing.T) Entry {
	t.Helper()
	return mustEntry(t, `{"pathId":"RELOCATE","matchPrefix":"relocate","direct":true,"requiredCapabilities":["relocate"],"cycleTimeP95":"2h","intake":["SLOT_RELOCATION"]}`)
}

// storedView is the GET shape the service answers for a defined entry: the
// declared fields, status ACTIVE and the duration in Go's String() form.
func storedView(t *testing.T, e Entry, mutate func(*Path)) *Path {
	t.Helper()
	p := e.Path
	p.Status = "ACTIVE"
	p.CycleTimeP95 = "2h0m0s"
	if mutate != nil {
		mutate(&p)
	}
	return &p
}

func TestPlan(t *testing.T) {
	relocate := relocateEntry(t)
	crossDock := mustEntry(t, `{"pathId":"CROSS_DOCK","matchPrefix":"cross-dock","direct":true,"requiredCapabilities":["dispatch"],"destinationLocationRole":"Shipping","cycleTimeP95":"1h","eligibility":{"requiredProductAttributes":["crossDock"]},"intake":["CUSTOMER_ORDER","STOCK_TRANSFER"]}`)
	twoIntakes := mustEntry(t, `{"pathId":"RELOCATE","matchPrefix":"relocate","direct":true,"requiredCapabilities":["relocate"],"cycleTimeP95":"2h","intake":["STOCK_TRANSFER","SLOT_RELOCATION"]}`)
	role := "WorkCenter"

	cases := []struct {
		name    string
		desired Entry
		stored  *Path
		want    action
		detail  string
	}{
		{"absent", relocate, nil, actionCreate, "absent"},
		{"identical, the store normalizes the duration", relocate, storedView(t, relocate, nil), actionNoop, "identical"},
		{"identical, an absent eligibility equals {}", relocate,
			storedView(t, relocate, func(p *Path) { p.Eligibility = &Eligibility{} }), actionNoop, "identical"},
		{"identical, intake compared as a set", twoIntakes,
			storedView(t, relocate, func(p *Path) { p.Intake = []string{"SLOT_RELOCATION", "STOCK_TRANSFER"} }), actionNoop, "identical"},
		{"identical, eligibility and destination role", crossDock,
			storedView(t, crossDock, func(p *Path) { p.CycleTimeP95 = "1h0m0s" }), actionNoop, "identical"},
		{"revisable: cycle time", relocate,
			storedView(t, relocate, func(p *Path) { p.CycleTimeP95 = "3h0m0s" }), actionRevise, "cycleTimeP95=10800s"},
		{"revisable: intake drift alone", relocate,
			storedView(t, relocate, func(p *Path) { p.Intake = []string{} }), actionRevise, "intake="},
		{"revisable: required capabilities", relocate,
			storedView(t, relocate, func(p *Path) { p.RequiredCapabilities = []string{"put"} }), actionRevise, ""},
		{"revisable: match prefix", relocate,
			storedView(t, relocate, func(p *Path) { p.MatchPrefix = "move" }), actionRevise, ""},
		{"revisable: a stored eligibility the declaration drops", relocate,
			storedView(t, relocate, func(p *Path) {
				p.Eligibility = &Eligibility{RequiredProductAttributes: []string{"slot-relocation"}}
			}), actionRevise, ""},
		{"revisable: eligibility attributes differ", crossDock,
			storedView(t, crossDock, func(p *Path) { p.Eligibility = &Eligibility{} }), actionRevise, ""},
		{"revisable: an older answer without the intake field", relocate,
			storedView(t, relocate, func(p *Path) { p.Intake = nil }), actionRevise, ""},
		{"immutable: direct differs", relocate,
			storedView(t, relocate, func(p *Path) { p.Direct = boolPtr(false) }), actionError, "immutable fields differ"},
		{"immutable: stored role, declared none", relocate,
			storedView(t, relocate, func(p *Path) { p.DestinationLocationRole = &role }), actionError, "immutable fields differ"},
		{"immutable: declared role, stored none", crossDock,
			storedView(t, crossDock, func(p *Path) { p.DestinationLocationRole = nil }), actionError, "immutable fields differ"},
		{"immutable: roles differ", crossDock,
			storedView(t, crossDock, func(p *Path) { p.DestinationLocationRole = &role }), actionError, "immutable fields differ"},
		{"deactivated", relocate,
			storedView(t, relocate, func(p *Path) { p.Status = "DEACTIVATED" }), actionError, "is DEACTIVATED"},
		{"deactivated wins over an immutable difference", relocate,
			storedView(t, relocate, func(p *Path) { p.Status = "DEACTIVATED"; p.Direct = boolPtr(false) }), actionError, "is DEACTIVATED"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, detail := plan(tc.desired, tc.stored)
			if got != tc.want {
				t.Fatalf("plan = %s (%s), want %s", got, detail, tc.want)
			}
			if !strings.Contains(detail, tc.detail) {
				t.Fatalf("detail %q does not contain %q", detail, tc.detail)
			}
		})
	}
}

func TestGoDurationSeconds(t *testing.T) {
	h, ok := goDurationSeconds("2h")
	if !ok {
		t.Fatal(`"2h" is a Go duration`)
	}
	h0m0s, _ := goDurationSeconds("2h0m0s")
	if h != h0m0s {
		t.Fatalf(`"2h" = %v, "2h0m0s" = %v`, h, h0m0s)
	}
	m90, _ := goDurationSeconds("90m")
	h30, _ := goDurationSeconds("1h30m0s")
	if m90 != h30 {
		t.Fatalf(`"90m" = %v, "1h30m0s" = %v`, m90, h30)
	}
	for _, text := range []string{"", "  ", "2 hours", "2", "-1h", "h"} {
		if _, ok := goDurationSeconds(text); ok {
			t.Fatalf("%q is not a Go duration", text)
		}
	}
	if trimmed, _ := goDurationSeconds(" 2h "); trimmed != h {
		t.Fatalf("a padded duration should still parse: %v", trimmed)
	}
}

func TestLoadRejectsAnIncompleteEntry(t *testing.T) {
	cases := map[string]string{
		`{"pathId":"X","matchPrefix":"x","requiredCapabilities":["x"],"cycleTimeP95":"1h"}`:            "must declare an intake array",
		`{"pathId":"X","matchPrefix":"","requiredCapabilities":["x"],"cycleTimeP95":"1h","intake":[]}`: "missing matchPrefix",
		`{"pathId":"X","matchPrefix":"x","requiredCapabilities":[],"cycleTimeP95":"1h","intake":[]}`:   "missing requiredCapabilities",
		`{"pathId":"X","matchPrefix":"x","requiredCapabilities":["x"],"intake":[]}`:                    "missing cycleTimeP95",
		`{"matchPrefix":"x","requiredCapabilities":["x"],"cycleTimeP95":"1h","intake":[]}`:             "missing pathId",
	}
	for raw, want := range cases {
		_, err := load([]byte(`{"paths":[` + raw + `]}`))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("load(%s) error = %v, want it to name %q", raw, err, want)
		}
	}
	if _, err := load([]byte(`{"paths": "nope"}`)); err == nil {
		t.Fatal("load accepted a non-array paths document")
	}
	if _, err := load([]byte(`{"paths":[{"pathId":"X","direct":"yes"}]}`)); err == nil {
		t.Fatal("load accepted a non-boolean direct")
	}
}

func TestLoadTheEmbeddedCatalogue(t *testing.T) {
	entries, err := load(catalogue.Paths())
	if err != nil {
		t.Fatalf("the embedded catalogue does not load: %v", err)
	}
	if len(entries) != 10 {
		t.Fatalf("embedded catalogue has %d entries, want 10", len(entries))
	}
	seen := map[string]bool{}
	for _, e := range entries {
		seen[e.PathID] = true
		if e.Intake == nil {
			t.Fatalf("%s declares no intake", e.PathID)
		}
	}
	for _, id := range []string{"PICK", "PACK", "REBIN", "SLAM", "RELOCATE", "DISPATCH", "REPLENISH", "FULL_CASE", "CROSS_DOCK", "BREAK_CASE"} {
		if !seen[id] {
			t.Fatalf("%s missing from the embedded catalogue", id)
		}
	}
}

func TestReviseBodySendsTheDeclaredRevisableKeysOnly(t *testing.T) {
	relocate := relocateEntry(t)
	body, err := reviseBody(relocate)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(got))
	for k := range got {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if !reflect.DeepEqual(keys, []string{"cycleTimeP95", "intake", "matchPrefix", "requiredCapabilities"}) {
		t.Fatalf("PUT body keys = %v", keys)
	}
	if string(got["intake"]) != `["SLOT_RELOCATION"]` {
		t.Fatalf("intake = %s", got["intake"])
	}

	empty := mustEntry(t, `{"pathId":"PACK","matchPrefix":"pack","direct":true,"requiredCapabilities":["pack"],"cycleTimeP95":"2h","intake":[]}`)
	body, _ = reviseBody(empty)
	if !strings.Contains(string(body), `"intake":[]`) {
		t.Fatalf("an empty declared intake was dropped from the PUT body: %s", body)
	}
	for _, forbidden := range []string{`"eligibility"`, `"pathId"`, `"direct"`, `"status"`} {
		if strings.Contains(string(body), forbidden) {
			t.Fatalf("PUT body carries %s: %s", forbidden, body)
		}
	}
}

func TestIdempotencyKeyIsAFunctionOfTheDeclaration(t *testing.T) {
	relocate := relocateEntry(t)
	key, err := idempotencyKey(relocate)
	if err != nil {
		t.Fatal(err)
	}
	again, _ := idempotencyKey(relocate)
	if key != again || !strings.HasPrefix(key, "seed-catalogue-RELOCATE-") || len(key) != len("seed-catalogue-RELOCATE-")+16 {
		t.Fatalf("key = %q / %q", key, again)
	}
	changed, _ := idempotencyKey(mustEntry(t, `{"pathId":"RELOCATE","matchPrefix":"relocate","direct":true,"requiredCapabilities":["relocate"],"cycleTimeP95":"3h","intake":["SLOT_RELOCATION"]}`))
	if changed == key {
		t.Fatal("a changed declaration minted the same key")
	}
	// Key order in the file must not matter: the key is over sorted keys.
	reordered, _ := idempotencyKey(mustEntry(t, `{"intake":["SLOT_RELOCATION"],"cycleTimeP95":"2h","requiredCapabilities":["relocate"],"direct":true,"matchPrefix":"relocate","pathId":"RELOCATE"}`))
	if reordered != key {
		t.Fatalf("key order changed the key: %q vs %q", reordered, key)
	}
}
