package processpath

import (
	"errors"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/domain/shared"
)

var propSources = []string{"CUSTOMER_ORDER", "STOCK_TRANSFER", "SLOT_RELOCATION", "INVENTORY_CONTROL", "REPLENISHMENT"}

// propSpec is one full set of the revisable fields, as a command carries it.
type propSpec struct {
	prefix string
	caps   []shared.Capability
	cycle  time.Duration
	elig   shared.Eligibility
	intake shared.Intake
}

func drawPropSpec(t *rapid.T, label string) propSpec {
	prefix := rapid.OneOf(
		rapid.SampledFrom([]string{"pick", "pack", "rebin"}),
		rapid.SampledFrom([]string{"", "PICK", "Pick", " "}),
	).Draw(t, label+"Prefix")
	caps := rapid.SliceOfN(rapid.SampledFrom([]shared.Capability{"pick", "pack", "rebin", "slam"}), 0, 3).Draw(t, label+"Caps")
	if rapid.IntRange(0, 4).Draw(t, label+"CapsOK") != 0 && len(caps) == 0 {
		caps = []shared.Capability{"pick"}
	}
	cycle := time.Duration(rapid.IntRange(-1, 4).Draw(t, label+"Hours")) * time.Hour
	var maxUnits *int
	if rapid.Bool().Draw(t, label+"HasMax") {
		n := rapid.IntRange(1, 3).Draw(t, label+"Max")
		maxUnits = &n
	}
	attr := rapid.SampledFrom([]string{"fragile", "hazmat", "bulky"})
	elig := shared.NewEligibility(maxUnits, rapid.SliceOfN(attr, 0, 2).Draw(t, label+"Req"), rapid.SliceOfN(attr, 0, 2).Draw(t, label+"Excl"), rapid.Bool().Draw(t, label+"NonSortable"))
	intake, err := shared.ParseIntake(rapid.SliceOfNDistinct(rapid.SampledFrom(propSources), 0, 3, rapid.ID[string]).Draw(t, label+"Intake"))
	if err != nil {
		t.Fatal(err)
	}
	return propSpec{prefix: prefix, caps: caps, cycle: cycle, elig: elig, intake: intake}
}

// wantReviseError is the oracle of validate: the first broken rule of the documented order.
func (s propSpec) wantError() error {
	switch {
	case s.prefix == "":
		return ErrEmptyMatchPrefix
	case s.prefix != strings.ToLower(s.prefix):
		return ErrMatchPrefixNotLowercase
	case len(s.caps) == 0:
		return ErrNoRequiredCapabilities
	case s.cycle <= 0:
		return ErrInvalidCycleTime
	}
	return nil
}

// TestDefineRejectsExactlyTheBrokenRulesProp: Define accepts a definition iff every rule holds, reports the first broken
// one in the documented order (id, prefix, capabilities, role, cycle time) and starts Active at version 1.
func TestDefineRejectsExactlyTheBrokenRulesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		spec := drawPropSpec(t, "def")
		id := rapid.SampledFrom([]shared.PathId{"", "PICK"}).Draw(t, "id")
		role := rapid.SampledFrom([]shared.DestinationLocationRole{"", "Drop", "WorkCenter", "Shipping", "Nowhere"}).Draw(t, "role")
		now := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
		p, err := Define(id, spec.prefix, true, spec.caps, role, spec.cycle, spec.elig, spec.intake, now)

		want := spec.wantError()
		if id == "" {
			want = ErrEmptyPathId
		} else if _, roleErr := shared.ParseDestinationLocationRole(string(role)); roleErr != nil && (want == nil || errors.Is(want, ErrInvalidCycleTime)) {
			want = shared.ErrInvalidDestinationLocationRole
		}
		if want != nil {
			if !errors.Is(err, want) || p != nil {
				t.Fatalf("Define(%q, %+v, role %q) = %v, %v, want %v", id, spec, role, p, err, want)
			}
			return
		}
		if err != nil || p == nil || !p.IsActive() || p.Version() != 1 || !p.CreatedAt().Equal(now) || !p.UpdatedAt().Equal(now) || p.ID() != id {
			t.Fatalf("Define(%q, %+v) = %+v, %v, want a fresh active path", id, spec, p, err)
		}
	})
}
