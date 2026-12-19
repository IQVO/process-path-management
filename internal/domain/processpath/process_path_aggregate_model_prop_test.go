package processpath

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/domain/shared"
)

// The model-based test of the ProcessPath aggregate (STANDARD section 2). The model is a
// plain record of the revisable fields, an active flag and two instants; it never calls the
// aggregate's validate or capabilitiesEqual. Every Revise is generated as the NEXT VALID
// definition with at most one injected fault (the fault kind names the refusal the model
// expects), so each documented refusal is drawn often at rapid's default 100 checks.

// mbFault is the single rule a generated Revise breaks ("" = none).
type mbFault string

const (
	mbNoFault      mbFault = ""
	mbEmptyPrefix  mbFault = "prefix-empty"
	mbUpperPrefix  mbFault = "prefix-case"
	mbNoCaps       mbFault = "caps"
	mbBadCycleTime mbFault = "cycle"
)

// mbSpec is the model's copy of the revisable fields, held as plain values; empty slices are nil.
type mbSpec struct {
	Prefix  string
	Caps    []shared.Capability
	Cycle   time.Duration
	HasMax  bool
	Max     int
	Req     []string
	Excl    []string
	NonSort bool
	Intake  []string // canonical: sorted, distinct
}

// mbPathView is everything a reader can observe of a ProcessPath, as plain values.
type mbPathView struct {
	ID      shared.PathId
	Direct  bool
	Role    shared.DestinationLocationRole
	Spec    mbSpec
	Status  Status
	Active  bool
	Created int64
	Updated int64
	Version int
}

func mbNil[T any](xs []T) []T {
	if len(xs) == 0 {
		return nil
	}
	return slices.Clone(xs)
}

func mbViewOf(p *ProcessPath) mbPathView {
	e := p.Eligibility()
	spec := mbSpec{
		Prefix: p.MatchPrefix(), Caps: mbNil(p.RequiredCapabilities()), Cycle: p.CycleTimeP95(),
		Req: mbNil(e.RequiredProductAttributes()), Excl: mbNil(e.ExcludedProductAttributes()), NonSort: e.NonSortable(),
		Intake: mbNil(p.Intake().Strings()),
	}
	if m := e.MaxUnitsPerLine(); m != nil {
		spec.HasMax, spec.Max = true, *m
	}
	return mbPathView{
		ID: p.ID(), Direct: p.Direct(), Role: p.DestinationLocationRole(), Spec: spec,
		Status: p.Status(), Active: p.IsActive(), Created: p.CreatedAt().UnixNano(), Updated: p.UpdatedAt().UnixNano(), Version: p.Version(),
	}
}

var (
	mbPrefixes = []string{"pick", "pack", "rebin", "a", "sort-2", "x_y"}
	mbCaps     = []shared.Capability{"pick", "pack", "rebin", "slam"}
	mbAttrs    = []string{"fragile", "hazmat", "bulky"}
	mbSources  = []string{"CUSTOMER_ORDER", "INVENTORY_CONTROL", "REPLENISHMENT", "SLOT_RELOCATION", "STOCK_TRANSFER"}
)

// mbCycle draws a strictly positive cycle time, with the 1ns boundary weighted in.
func mbCycle(t *rapid.T, label string) time.Duration {
	return rapid.SampledFrom([]time.Duration{time.Nanosecond, 2 * time.Nanosecond, time.Hour, 90 * time.Minute, 4 * time.Hour}).Draw(t, label)
}

func mbIntake(t *rapid.T, label string) []string {
	picked := rapid.SliceOfNDistinct(rapid.SampledFrom(mbSources), 0, 3, rapid.ID[string]).Draw(t, label)
	slices.Sort(picked)
	return mbNil(picked)
}

func mbValidSpec(t *rapid.T, label string) mbSpec {
	s := mbSpec{
		Prefix:  rapid.SampledFrom(mbPrefixes).Draw(t, label+"Prefix"),
		Caps:    rapid.SliceOfN(rapid.SampledFrom(mbCaps), 1, 3).Draw(t, label+"Caps"),
		Cycle:   mbCycle(t, label+"Cycle"),
		HasMax:  rapid.Bool().Draw(t, label+"HasMax"),
		Req:     mbNil(rapid.SliceOfN(rapid.SampledFrom(mbAttrs), 0, 2).Draw(t, label+"Req")),
		Excl:    mbNil(rapid.SliceOfN(rapid.SampledFrom(mbAttrs), 0, 2).Draw(t, label+"Excl")),
		NonSort: rapid.Bool().Draw(t, label+"NonSort"),
		Intake:  mbIntake(t, label+"Intake"),
	}
	if s.HasMax {
		s.Max = rapid.IntRange(0, 3).Draw(t, label+"Max")
	}
	return s
}

// mbTweak returns cur with exactly one field redrawn (the redraw may land on the same value).
func mbTweak(t *rapid.T, cur mbSpec) mbSpec {
	next := cur
	next.Caps, next.Req, next.Excl, next.Intake = mbNil(cur.Caps), mbNil(cur.Req), mbNil(cur.Excl), mbNil(cur.Intake)
	switch rapid.IntRange(0, 8).Draw(t, "tweak") {
	case 0:
		next.Prefix = rapid.SampledFrom(mbPrefixes).Draw(t, "tweakPrefix")
	case 1: // same length, one element replaced
		i := rapid.IntRange(0, len(next.Caps)-1).Draw(t, "tweakCapAt")
		next.Caps[i] = rapid.SampledFrom(mbCaps).Draw(t, "tweakCap")
	case 2: // one capability more or one less (never none)
		if len(next.Caps) > 1 && rapid.Bool().Draw(t, "dropCap") {
			next.Caps = next.Caps[:len(next.Caps)-1]
		} else {
			next.Caps = append(next.Caps, rapid.SampledFrom(mbCaps).Draw(t, "addCap"))
		}
	case 3:
		next.Cycle = mbCycle(t, "tweakCycle")
	case 4:
		next.HasMax = rapid.Bool().Draw(t, "tweakHasMax")
		next.Max = 0
		if next.HasMax {
			next.Max = rapid.IntRange(0, 3).Draw(t, "tweakMax")
		}
	case 5:
		next.Req = mbNil(rapid.SliceOfN(rapid.SampledFrom(mbAttrs), 0, 2).Draw(t, "tweakReq"))
	case 6:
		next.Excl = mbNil(rapid.SliceOfN(rapid.SampledFrom(mbAttrs), 0, 2).Draw(t, "tweakExcl"))
	case 7:
		next.NonSort = !next.NonSort
	default:
		next.Intake = mbIntake(t, "tweakIntake")
	}
	return next
}

// mbInject breaks exactly one rule of an otherwise valid spec.
func mbInject(t *rapid.T, s mbSpec) (mbSpec, mbFault) {
	fault := rapid.SampledFrom([]mbFault{mbEmptyPrefix, mbUpperPrefix, mbNoCaps, mbBadCycleTime}).Draw(t, "fault")
	switch fault {
	case mbEmptyPrefix:
		s.Prefix = ""
	case mbUpperPrefix:
		s.Prefix = rapid.SampledFrom([]string{"PICK", "Pick", "pIck", "packZ", "Äpfel"}).Draw(t, "upperPrefix")
	case mbNoCaps:
		s.Caps = nil
	default:
		s.Cycle = rapid.SampledFrom([]time.Duration{0, -time.Nanosecond, -time.Hour}).Draw(t, "badCycle")
	}
	return s, fault
}

// mbArgs turns a model spec into the arguments a caller passes (fresh slices the test owns).
func mbArgs(t *rapid.T, s mbSpec) ([]shared.Capability, shared.Eligibility, shared.Intake, []string, []string) {
	var maxUnits *int
	if s.HasMax {
		n := s.Max
		maxUnits = &n
	}
	req, excl := slices.Clone(s.Req), slices.Clone(s.Excl)
	elig := shared.NewEligibility(maxUnits, req, excl, s.NonSort)
	if maxUnits != nil {
		*maxUnits = 99 // the caller reusing its pointer must not reach the path
	}
	order := rapid.Permutation(slices.Clone(s.Intake)).Draw(t, "intakeOrder")
	intake, err := shared.ParseIntake(order)
	if err != nil {
		t.Fatalf("ParseIntake(%v) = %v", order, err)
	}
	return slices.Clone(s.Caps), elig, intake, req, excl
}

// mbScribble overwrites every element of the slices a caller handed over.
func mbScribble(caps []shared.Capability, req, excl []string) {
	for i := range caps {
		caps[i] = "scribbled"
	}
	for i := range req {
		req[i] = "scribbled"
	}
	for i := range excl {
		excl[i] = "scribbled"
	}
}

var mbFaultErr = map[mbFault]error{
	mbEmptyPrefix: ErrEmptyMatchPrefix, mbUpperPrefix: ErrMatchPrefixNotLowercase,
	mbNoCaps: ErrNoRequiredCapabilities, mbBadCycleTime: ErrInvalidCycleTime,
}

type mbPathHarness struct {
	cov *modelCoverage
	p   *ProcessPath

	// the model
	id      shared.PathId
	direct  bool
	role    shared.DestinationLocationRole
	cur     mbSpec
	active  bool
	created time.Time
	updated time.Time
	now     time.Time
}

func (h *mbPathHarness) tick(t *rapid.T) {
	h.now = h.now.Add(time.Duration(rapid.IntRange(0, 3).Draw(t, "ticks")) * (time.Minute + 789*time.Nanosecond))
}

func (h *mbPathHarness) want() mbPathView {
	status := StatusDeactivated
	if h.active {
		status = StatusActive
	}
	return mbPathView{
		ID: h.id, Direct: h.direct, Role: h.role, Spec: h.cur, Status: status, Active: h.active,
		Created: h.created.UnixNano(), Updated: h.updated.UnixNano(), Version: 1,
	}
}

// predictRevise is the model's answer: the refusal (status first, then the injected rule) or change/no-op.
func (h *mbPathHarness) predictRevise(next mbSpec, fault mbFault) (string, error) {
	switch {
	case !h.active:
		return "refused:deactivated", ErrPathDeactivated
	case fault != mbNoFault:
		return "refused:" + string(fault), mbFaultErr[fault]
	case reflect.DeepEqual(next, h.cur):
		return "noop:revise", nil
	}
	return "ok:revise", nil
}

func (h *mbPathHarness) revise(t *rapid.T) {
	h.tick(t)
	var next mbSpec
	switch rapid.IntRange(0, 5).Draw(t, "mode") {
	case 0:
		next = h.cur // the no-op revision: exactly the current values
	case 1, 2:
		next = mbTweak(t, h.cur)
	case 3:
		next = mbValidSpec(t, "fresh")
	default:
		next = mbTweak(t, h.cur)
	}
	fault := mbNoFault
	if rapid.IntRange(0, 2).Draw(t, "broken") == 0 {
		next, fault = mbInject(t, next)
	}
	label, wantErr := h.predictRevise(next, fault)
	caps, elig, intake, req, excl := mbArgs(t, next)
	changed, err := h.p.Revise(next.Prefix, caps, next.Cycle, elig, intake, h.now)
	mbScribble(caps, req, excl)
	if wantErr != nil {
		if !errors.Is(err, wantErr) || changed {
			t.Fatalf("Revise(%+v) = %v, %v; model: %s (%v)", next, changed, err, label, wantErr)
		}
	} else if err != nil || changed != (label == "ok:revise") {
		t.Fatalf("Revise(%+v) = %v, %v; model: %s", next, changed, err, label)
	}
	if label == "ok:revise" {
		h.cur, h.updated = next, h.now
	}
	h.cov.hit(label)
	h.check(t)
}

func (h *mbPathHarness) deactivate(t *rapid.T) {
	h.tick(t)
	h.p.Deactivate(h.now)
	if h.active {
		h.active, h.updated = false, h.now
		h.cov.hit("ok:deactivate")
	} else {
		h.cov.hit("noop:deactivate")
	}
	h.check(t)
}

// check is the invariant: the aggregate equals the model, a reader's copy cannot reach it, a
// Rehydrate from the getters is the same path, and the construction rules still hold.
func (h *mbPathHarness) check(t *rapid.T) {
	want := h.want()
	if got := mbViewOf(h.p); !reflect.DeepEqual(got, want) {
		t.Fatalf("path = %+v\nmodel = %+v", got, want)
	}
	caps := h.p.RequiredCapabilities()
	caps[0] = "scribbled"
	e := h.p.Eligibility()
	if m := e.MaxUnitsPerLine(); m != nil {
		*m = 1000
	}
	mbScribble(nil, e.RequiredProductAttributes(), e.ExcludedProductAttributes())
	if got := mbViewOf(h.p); !reflect.DeepEqual(got, want) {
		t.Fatalf("a reader's copy changed the path: %+v", got)
	}
	back := Rehydrate(h.p.ID(), h.p.MatchPrefix(), h.p.Direct(), h.p.RequiredCapabilities(), h.p.DestinationLocationRole(),
		h.p.CycleTimeP95(), h.p.Eligibility(), h.p.Intake(), h.p.Status(), h.p.CreatedAt(), h.p.UpdatedAt(), h.p.Version())
	if got := mbViewOf(back); !reflect.DeepEqual(got, want) {
		t.Fatalf("Rehydrate(getters) = %+v\nmodel = %+v", got, want)
	}
	if want.Spec.Prefix == "" || len(want.Spec.Caps) == 0 || want.Spec.Cycle <= 0 {
		t.Fatalf("model left the legal set: %+v", want.Spec)
	}
}

func (h *mbPathHarness) state() string { return string(h.want().Status) }

func runProcessPathModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		start := mbValidSpec(t, "start")
		now := time.Date(2026, 10, 1, 8, 0, 0, 123456789, time.FixedZone("BRT", -3*60*60))
		h := &mbPathHarness{
			cov:    cov,
			id:     rapid.SampledFrom([]shared.PathId{"PICK", "P", "rebin-01"}).Draw(t, "id"),
			direct: rapid.Bool().Draw(t, "direct"),
			role: rapid.SampledFrom([]shared.DestinationLocationRole{shared.DestinationLocationRoleUnset, shared.DestinationLocationRoleDrop,
				shared.DestinationLocationRoleWorkCenter, shared.DestinationLocationRoleShipping}).Draw(t, "role"),
			cur: start, active: true, created: now, updated: now, now: now,
		}
		caps, elig, intake, req, excl := mbArgs(t, start)
		p, err := Define(h.id, start.Prefix, h.direct, caps, h.role, start.Cycle, elig, intake, now)
		if err != nil {
			t.Fatalf("Define(%+v) = %v", start, err)
		}
		mbScribble(caps, req, excl)
		h.p = p
		h.check(t)
		// three revise keys against one deactivate: Deactivate is absorbing, so a uniform menu would
		// leave the active revise outcomes rare.
		cov.repeat(t, map[string]func(*rapid.T){
			"revise": h.revise, "reviseMore": h.revise, "reviseAgain": h.revise, "deactivate": h.deactivate,
		}, h.check, h.state)
	})
}

// TestProcessPathModelProp runs random Revise / Deactivate sequences (valid, no-op, one rule broken, after
// deactivation) against the model: every return value and error, every observable field, reader copies,
// Rehydrate(getters) and the construction rules.
func TestProcessPathModelProp(t *testing.T) {
	runProcessPathModel(t, nil)
}

// TestProcessPathModelPropCoverage: at rapid's default 100 checks the generator reaches both states and every
// outcome of both commands (each refusal kind, no-op and change; first and repeated deactivation).
func TestProcessPathModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runProcessPathModel(t, cov)
	cov.require(t, []string{string(StatusActive), string(StatusDeactivated)},
		"ok:revise", "noop:revise", "refused:deactivated", "refused:prefix-empty", "refused:prefix-case",
		"refused:caps", "refused:cycle", "ok:deactivate", "noop:deactivate")
}
