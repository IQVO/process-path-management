package processpath

import (
	"errors"
	"slices"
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

func (s propSpec) equal(o propSpec) bool {
	return s.prefix == o.prefix && slices.Equal(s.caps, o.caps) && s.cycle == o.cycle && s.elig.Equal(o.elig) && s.intake.Equal(o.intake)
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

// propPathModel is the oracle of one ProcessPath: the identity fields never move, the revisable ones change only
// through an accepted, different Revise, a deactivated path is frozen, and updatedAt moves exactly on a real change.
type propPathModel struct {
	p         *ProcessPath
	now       time.Time
	cur       propSpec
	active    bool
	createdAt time.Time
	updatedAt time.Time
	role      shared.DestinationLocationRole
	direct    bool
}

func (m *propPathModel) tick(t *rapid.T) {
	m.now = m.now.Add(time.Duration(rapid.IntRange(0, 90).Draw(t, "minutes")) * time.Minute)
}

// tweaked is the current spec with exactly one field replaced by a different valid value.
func (m *propPathModel) tweaked(t *rapid.T) propSpec {
	next := m.cur
	switch rapid.IntRange(0, 4).Draw(t, "field") {
	case 0:
		next.prefix = rapid.SampledFrom([]string{"pick", "pack", "rebin"}).Draw(t, "prefix")
	case 1:
		next.caps = rapid.SliceOfN(rapid.SampledFrom([]shared.Capability{"pick", "pack", "rebin", "slam"}), 1, 3).Draw(t, "caps")
	case 2:
		next.cycle = time.Duration(rapid.IntRange(1, 4).Draw(t, "hours")) * time.Hour
	case 3:
		maxUnits := rapid.IntRange(1, 3).Draw(t, "max")
		next.elig = shared.NewEligibility(&maxUnits, nil, nil, rapid.Bool().Draw(t, "nonSortable"))
	default:
		in, err := shared.ParseIntake(rapid.SliceOfNDistinct(rapid.SampledFrom(propSources), 0, 3, rapid.ID[string]).Draw(t, "intake"))
		if err != nil {
			t.Fatal(err)
		}
		next.intake = in
	}
	return next
}

func (m *propPathModel) revise(t *rapid.T) {
	m.tick(t)
	next := drawPropSpec(t, "next")
	switch rapid.IntRange(0, 3).Draw(t, "mode") {
	case 0:
		next = m.cur // the no-op revision
	case 1:
		next = m.tweaked(t) // the current values with exactly one field changed
	}
	passed := append([]shared.Capability(nil), next.caps...)
	changed, err := m.p.Revise(next.prefix, passed, next.cycle, next.elig, next.intake, m.now)
	for i := range passed {
		passed[i] = "mutated-by-caller"
	}
	m.settle(t, next, changed, err)
}

// settle checks the outcome of Revise against the oracle and moves the oracle on an accepted change.
func (m *propPathModel) settle(t *rapid.T, next propSpec, changed bool, err error) {
	switch want := next.wantError(); {
	case !m.active:
		if !errors.Is(err, ErrPathDeactivated) || changed {
			t.Fatalf("Revise on a deactivated path = %v, %v, want ErrPathDeactivated", changed, err)
		}
	case want != nil:
		if !errors.Is(err, want) || changed {
			t.Fatalf("Revise(%+v) = %v, %v, want %v", next, changed, err, want)
		}
	case next.equal(m.cur):
		if err != nil || changed {
			t.Fatalf("Revise with the current values = %v, %v, want an unchanged success", changed, err)
		}
	default:
		if err != nil || !changed {
			t.Fatalf("Revise(%+v) = %v, %v, want a change", next, changed, err)
		}
		m.cur, m.updatedAt = next, m.now
	}
}

func (m *propPathModel) deactivate(t *rapid.T) {
	m.tick(t)
	m.p.Deactivate(m.now)
	if m.active {
		m.active, m.updatedAt = false, m.now
	}
}

// check holds after every step: the aggregate agrees with the oracle, hands out copies, and survives Rehydrate.
func (m *propPathModel) check(t *rapid.T) {
	m.checkFields(t)
	m.checkIdentity(t)
	m.checkCopies(t)
}

func (m *propPathModel) checkFields(t *rapid.T) {
	p := m.p
	if p.MatchPrefix() != m.cur.prefix || !slices.Equal(p.RequiredCapabilities(), m.cur.caps) || p.CycleTimeP95() != m.cur.cycle ||
		!p.Eligibility().Equal(m.cur.elig) || !p.Intake().Equal(m.cur.intake) {
		t.Fatalf("aggregate = %q %v %v, oracle = %+v", p.MatchPrefix(), p.RequiredCapabilities(), p.CycleTimeP95(), m.cur)
	}
	if len(p.RequiredCapabilities()) == 0 || p.CycleTimeP95() <= 0 || p.MatchPrefix() == "" || p.MatchPrefix() != strings.ToLower(p.MatchPrefix()) {
		t.Fatalf("construction invariant broken: %q %v %v", p.MatchPrefix(), p.RequiredCapabilities(), p.CycleTimeP95())
	}
}

func (m *propPathModel) checkIdentity(t *rapid.T) {
	p := m.p
	if p.IsActive() != m.active || (p.Status() == StatusActive) != m.active || (p.Status() == StatusDeactivated) == m.active {
		t.Fatalf("status = %s, oracle active = %v", p.Status(), m.active)
	}
	if p.ID() != "PICK" || p.Direct() != m.direct || p.DestinationLocationRole() != m.role || !p.CreatedAt().Equal(m.createdAt) || !p.UpdatedAt().Equal(m.updatedAt) {
		t.Fatalf("identity or timestamps drifted: id %s direct %v role %q created %v updated %v, want updated %v", p.ID(), p.Direct(), p.DestinationLocationRole(), p.CreatedAt(), p.UpdatedAt(), m.updatedAt)
	}
}

func (m *propPathModel) checkCopies(t *rapid.T) {
	p := m.p
	caps := p.RequiredCapabilities()
	for i := range caps {
		caps[i] = "mutated-by-reader"
	}
	if !slices.Equal(p.RequiredCapabilities(), m.cur.caps) {
		t.Fatalf("RequiredCapabilities leaks its backing slice: %v", p.RequiredCapabilities())
	}
	back := Rehydrate(p.ID(), p.MatchPrefix(), p.Direct(), p.RequiredCapabilities(), p.DestinationLocationRole(), p.CycleTimeP95(), p.Eligibility(), p.Intake(), p.Status(), p.CreatedAt(), p.UpdatedAt(), p.Version())
	if back.IsActive() != p.IsActive() || back.MatchPrefix() != p.MatchPrefix() || !back.UpdatedAt().Equal(p.UpdatedAt()) || !back.Intake().Equal(p.Intake()) {
		t.Fatalf("Rehydrate(accessors) differs from the original")
	}
}

// TestProcessPathFollowsItsModel runs random Revise / Deactivate sequences (valid, invalid, no-op and post-deactivation
// revisions) against the oracle above.
func TestProcessPathFollowsItsModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		now := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
		role := rapid.SampledFrom([]shared.DestinationLocationRole{shared.DestinationLocationRoleUnset, shared.DestinationLocationRoleDrop, shared.DestinationLocationRoleWorkCenter, shared.DestinationLocationRoleShipping}).Draw(t, "role")
		direct := rapid.Bool().Draw(t, "direct")
		start := propSpec{prefix: "pick", caps: []shared.Capability{"pick"}, cycle: 2 * time.Hour}
		p, err := Define("PICK", start.prefix, direct, start.caps, role, start.cycle, start.elig, start.intake, now)
		if err != nil {
			t.Fatal(err)
		}
		m := &propPathModel{p: p, now: now, cur: start, active: true, createdAt: now, updatedAt: now, role: role, direct: direct}
		m.check(t)
		t.Repeat(map[string]func(*rapid.T){"revise": m.revise, "deactivate": m.deactivate, "": m.check})
	})
}

// TestDefineRejectsExactlyTheBrokenRules: Define accepts a definition iff every rule holds, reports the first broken
// one in the documented order (id, prefix, capabilities, role, cycle time) and starts Active at version 1.
func TestDefineRejectsExactlyTheBrokenRules(t *testing.T) {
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
