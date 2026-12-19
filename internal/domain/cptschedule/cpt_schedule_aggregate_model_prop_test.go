package cptschedule

import (
	"errors"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/domain/shared"
)

// The model-based test of the CPTSchedule aggregate (STANDARD section 2). The model is the
// zone, an ordered list of plain cutoff records and two instants; it never calls validate or
// cutoffsEqual. Every Revise is the NEXT VALID schedule (same, one field of one cutoff changed,
// a cutoff added/dropped/moved, a new zone, a fresh schedule) with at most one injected fault
// whose kind names the refusal the model expects.

type mbFault string

const (
	mbNoFault     mbFault = ""
	mbEmptyZone   mbFault = "zone-empty"
	mbUnknownZone mbFault = "zone-invalid"
	mbNoCutoffs   mbFault = "no-cutoffs"
	mbDuplicateID mbFault = "duplicate"
)

var mbFaultErr = map[mbFault]error{
	mbEmptyZone: ErrEmptyTimezone, mbUnknownZone: ErrInvalidTimezone, mbNoCutoffs: ErrNoCutoffs, mbDuplicateID: ErrDuplicateCptId,
}

// mbCut is the model's copy of one cutoff.
type mbCut struct {
	ID    string
	Local string
	Days  []Weekday
	Ship  string
	Paths []shared.PathId
}

// mbScheduleView is everything a reader can observe of a CPTSchedule, as plain values.
type mbScheduleView struct {
	Site    shared.SiteId
	Zone    string
	Cutoffs []mbCut
	All     []shared.PathId
	Created int64
	Updated int64
	Version int
}

var (
	mbZones  = []string{"UTC", "America/Sao_Paulo", "Europe/Berlin", "Asia/Tokyo"}
	mbIDs    = []string{"c1", "c2", "c3", "c4", "c5", "c6"}
	mbLocals = []string{"00:00", "09:30", "15:00", "23:59"}
	mbDays   = []Weekday{Monday, Tuesday, Wednesday, Thursday, Friday, Saturday, Sunday}
	mbShips  = []string{"ground", "air", "x"}
	mbPaths  = []shared.PathId{"PICK", "PACK", "REBIN", "SLAM"}
)

func mbCutsOf(cs []Cutoff) []mbCut {
	out := make([]mbCut, 0, len(cs))
	for _, c := range cs {
		out = append(out, mbCut{ID: c.CptId(), Local: c.LocalTime(), Days: c.DaysOfWeek(), Ship: c.ShipMethod(), Paths: c.EligiblePathIds()})
	}
	return out
}

func mbViewOf(s *CPTSchedule) mbScheduleView {
	return mbScheduleView{
		Site: s.SiteId(), Zone: s.Timezone(), Cutoffs: mbCutsOf(s.Cutoffs()), All: s.AllEligiblePathIds(),
		Created: s.CreatedAt().UnixNano(), Updated: s.UpdatedAt().UnixNano(), Version: s.Version(),
	}
}

// mbUnion is the model's sorted, distinct union of every cutoff's path ids (nil when none).
func mbUnion(cuts []mbCut) []shared.PathId {
	set := map[shared.PathId]bool{}
	for _, c := range cuts {
		for _, p := range c.Paths {
			set[p] = true
		}
	}
	var out []shared.PathId
	for p := range set {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func mbCutDraw(t *rapid.T, id string) mbCut {
	return mbCut{
		ID:    id,
		Local: rapid.SampledFrom(mbLocals).Draw(t, "local"),
		Days:  rapid.SliceOfN(rapid.SampledFrom(mbDays), 1, 3).Draw(t, "days"),
		Ship:  rapid.SampledFrom(mbShips).Draw(t, "ship"),
		Paths: rapid.SliceOfN(rapid.SampledFrom(mbPaths), 1, 3).Draw(t, "paths"),
	}
}

func mbFreshCuts(t *rapid.T) []mbCut {
	ids := rapid.SliceOfNDistinct(rapid.SampledFrom(mbIDs), 1, 3, rapid.ID[string]).Draw(t, "ids")
	out := make([]mbCut, 0, len(ids))
	for _, id := range ids {
		out = append(out, mbCutDraw(t, id))
	}
	return out
}

func mbCloneCuts(cs []mbCut) []mbCut {
	out := make([]mbCut, len(cs))
	for i, c := range cs {
		out[i] = mbCut{ID: c.ID, Local: c.Local, Days: slices.Clone(c.Days), Ship: c.Ship, Paths: slices.Clone(c.Paths)}
	}
	return out
}

// mbUnusedID is the first of c1, c2, ... that no cutoff of cs carries.
func mbUnusedID(cs []mbCut) string {
	for n := 1; ; n++ {
		id := "c" + strconv.Itoa(n)
		if !slices.ContainsFunc(cs, func(c mbCut) bool { return c.ID == id }) {
			return id
		}
	}
}

// mbTweakCut changes one field of one cutoff (the redraw may land on the same value).
func mbTweakCut(t *rapid.T, cs []mbCut) {
	i := rapid.IntRange(0, len(cs)-1).Draw(t, "cutAt")
	c := &cs[i]
	switch rapid.IntRange(0, 6).Draw(t, "cutField") {
	case 0:
		c.ID = mbUnusedID(cs)
	case 1:
		c.Local = rapid.SampledFrom(mbLocals).Draw(t, "tweakLocal")
	case 2: // same length, one day replaced
		c.Days[rapid.IntRange(0, len(c.Days)-1).Draw(t, "dayAt")] = rapid.SampledFrom(mbDays).Draw(t, "tweakDay")
	case 3:
		c.Days = append(c.Days, rapid.SampledFrom(mbDays).Draw(t, "addDay"))
	case 4:
		c.Ship = rapid.SampledFrom(mbShips).Draw(t, "tweakShip")
	case 5: // same length, one path replaced
		c.Paths[rapid.IntRange(0, len(c.Paths)-1).Draw(t, "pathAt")] = rapid.SampledFrom(mbPaths).Draw(t, "tweakPath")
	default:
		if len(c.Paths) > 1 && rapid.Bool().Draw(t, "dropPath") {
			c.Paths = c.Paths[1:]
		} else {
			c.Paths = append(c.Paths, rapid.SampledFrom(mbPaths).Draw(t, "addPath"))
		}
	}
}

// mbNext draws the next valid (zone, cutoffs) from the current model.
func (h *mbScheduleHarness) mbNext(t *rapid.T) (string, []mbCut) {
	zone, cuts := h.zone, mbCloneCuts(h.cuts)
	switch rapid.IntRange(0, 6).Draw(t, "mode") {
	case 0: // the same content
	case 1, 2:
		mbTweakCut(t, cuts)
	case 3:
		if len(cuts) > 1 && rapid.Bool().Draw(t, "drop") {
			cuts = slices.Delete(cuts, 0, 1)
		} else {
			cuts = append(cuts, mbCutDraw(t, mbUnusedID(cuts)))
		}
	case 4:
		if len(cuts) > 1 {
			cuts[0], cuts[len(cuts)-1] = cuts[len(cuts)-1], cuts[0]
		}
		zone = rapid.SampledFrom(mbZones).Draw(t, "zone")
	case 5:
		zone = rapid.SampledFrom(mbZones).Draw(t, "zone")
	default:
		zone, cuts = rapid.SampledFrom(mbZones).Draw(t, "freshZone"), mbFreshCuts(t)
	}
	return zone, cuts
}

func mbInject(t *rapid.T, zone string, cuts []mbCut) (string, []mbCut, mbFault) {
	fault := rapid.SampledFrom([]mbFault{mbEmptyZone, mbUnknownZone, mbNoCutoffs, mbDuplicateID}).Draw(t, "fault")
	switch fault {
	case mbEmptyZone:
		zone = ""
	case mbUnknownZone:
		zone = rapid.SampledFrom([]string{"Mars/Olympus", "America/Atlantis", "GMT+99"}).Draw(t, "badZone")
	case mbNoCutoffs:
		cuts = nil
	default:
		dup := cuts[rapid.IntRange(0, len(cuts)-1).Draw(t, "dupOf")]
		cuts = append(cuts, mbCutDraw(t, dup.ID))
	}
	return zone, cuts, fault
}

func mbBuild(t *rapid.T, cuts []mbCut) []Cutoff {
	out := make([]Cutoff, 0, len(cuts))
	for _, c := range cuts {
		days, paths := slices.Clone(c.Days), slices.Clone(c.Paths)
		built, err := NewCutoff(c.ID, c.Local, days, c.Ship, paths)
		if err != nil {
			t.Fatalf("NewCutoff(%+v) = %v", c, err)
		}
		days[0], paths[0] = "scribbled", "scribbled" // the caller reusing its slices must not reach the cutoff
		out = append(out, built)
	}
	if cuts == nil {
		return nil
	}
	return out
}

type mbScheduleHarness struct {
	cov *modelCoverage
	s   *CPTSchedule

	site    shared.SiteId
	zone    string
	cuts    []mbCut
	created time.Time
	updated time.Time
	now     time.Time
}

func (h *mbScheduleHarness) want() mbScheduleView {
	return mbScheduleView{
		Site: h.site, Zone: h.zone, Cutoffs: mbCloneCuts(h.cuts), All: mbUnion(h.cuts),
		Created: h.created.UnixNano(), Updated: h.updated.UnixNano(), Version: 1,
	}
}

// wantEvent is the CPTScheduleChanged the model expects for the current schedule at instant at.
func (h *mbScheduleHarness) wantEvent(at time.Time) CPTScheduleChanged {
	snaps := make([]CutoffSnapshot, 0, len(h.cuts))
	for _, c := range mbCloneCuts(h.cuts) {
		snaps = append(snaps, CutoffSnapshot{CptId: c.ID, LocalTime: c.Local, DaysOfWeek: c.Days, ShipMethod: c.Ship, EligiblePathIds: c.Paths})
	}
	return CPTScheduleChanged{SiteId: h.site, Timezone: h.zone, Cutoffs: snaps, At: at}
}

func (h *mbScheduleHarness) predict(zone string, cuts []mbCut, fault mbFault) (string, error) {
	switch {
	case fault != mbNoFault:
		return "refused:" + string(fault), mbFaultErr[fault]
	case zone == h.zone && reflect.DeepEqual(cuts, h.cuts):
		return "noop:revise", nil
	}
	return "ok:revise", nil
}

func (h *mbScheduleHarness) revise(t *rapid.T) {
	h.now = h.now.Add(time.Duration(rapid.IntRange(0, 3).Draw(t, "ticks")) * (time.Minute + 789*time.Nanosecond))
	zone, cuts := h.mbNext(t)
	fault := mbNoFault
	if rapid.IntRange(0, 2).Draw(t, "broken") == 0 {
		zone, cuts, fault = mbInject(t, zone, cuts)
	}
	label, wantErr := h.predict(zone, cuts, fault)
	arg := mbBuild(t, cuts)
	changed, err := h.s.Revise(zone, arg, h.now)
	if len(arg) > 0 {
		arg[0] = Cutoff{} // the caller reusing its slice must not reach the schedule
	}
	if wantErr != nil {
		if !errors.Is(err, wantErr) || changed {
			t.Fatalf("Revise(%q, %+v) = %v, %v; model: %s", zone, cuts, changed, err, label)
		}
	} else if err != nil || changed != (label == "ok:revise") {
		t.Fatalf("Revise(%q, %+v) = %v, %v; model: %s", zone, cuts, changed, err, label)
	}
	if label == "ok:revise" {
		h.zone, h.cuts, h.updated = zone, cuts, h.now
		if got, want := ToSnapshot(h.s, h.now), h.wantEvent(h.now); !reflect.DeepEqual(got, want) {
			t.Fatalf("CPTScheduleChanged = %+v\nmodel = %+v", got, want)
		}
	}
	h.cov.hit(label)
	h.check(t)
}

// check is the invariant: the schedule equals the model, the event built from it carries exactly the model's
// schedule, readers' copies cannot reach it, and a Rehydrate from the getters is the same schedule.
func (h *mbScheduleHarness) check(t *rapid.T) {
	want := h.want()
	if got := mbViewOf(h.s); !reflect.DeepEqual(got, want) {
		t.Fatalf("schedule = %+v\nmodel = %+v", got, want)
	}
	ev := ToSnapshot(h.s, h.now)
	if !reflect.DeepEqual(ev, h.wantEvent(h.now)) {
		t.Fatalf("ToSnapshot = %+v\nmodel = %+v", ev, h.wantEvent(h.now))
	}
	ev.Cutoffs[0].DaysOfWeek[0], ev.Cutoffs[0].EligiblePathIds[0] = "scribbled", "scribbled"
	cs := h.s.Cutoffs()
	cs[0].DaysOfWeek()[0] = "scribbled"
	cs[0] = Cutoff{}
	h.s.AllEligiblePathIds()[0] = "scribbled"
	if got := mbViewOf(h.s); !reflect.DeepEqual(got, want) {
		t.Fatalf("a reader's copy changed the schedule: %+v", got)
	}
	back := Rehydrate(h.s.SiteId(), h.s.Timezone(), h.s.Cutoffs(), h.s.CreatedAt(), h.s.UpdatedAt(), h.s.Version())
	if got := mbViewOf(back); !reflect.DeepEqual(got, want) {
		t.Fatalf("Rehydrate(getters) = %+v\nmodel = %+v", got, want)
	}
	if !slices.Contains(mbZones, want.Zone) || len(want.Cutoffs) == 0 {
		t.Fatalf("model left the legal set: %+v", want)
	}
}

func (h *mbScheduleHarness) state() string {
	if len(h.cuts) == 1 {
		return "ONE_CUTOFF"
	}
	return "MANY_CUTOFFS"
}

func runCPTScheduleModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		now := time.Date(2026, 10, 1, 8, 0, 0, 123456789, time.FixedZone("BRT", -3*60*60))
		h := &mbScheduleHarness{
			cov: cov, site: rapid.SampledFrom([]shared.SiteId{"sp1", "s", "GRU-9"}).Draw(t, "site"),
			zone: rapid.SampledFrom(mbZones).Draw(t, "startZone"), cuts: mbFreshCuts(t), created: now, updated: now, now: now,
		}
		arg := mbBuild(t, h.cuts)
		s, err := Define(h.site, h.zone, arg, now)
		if err != nil {
			t.Fatalf("Define(%q, %+v) = %v", h.zone, h.cuts, err)
		}
		arg[0] = Cutoff{}
		h.s = s
		h.check(t)
		cov.repeat(t, map[string]func(*rapid.T){"revise": h.revise}, h.check, h.state)
	})
}

// TestCPTScheduleModelProp runs random Revise sequences (same content, one field of one cutoff changed, cutoffs
// added/dropped/moved, new zone, fresh schedule, one rule broken) against the model: return values, errors, the
// CPTScheduleChanged payload, AllEligiblePathIds, reader copies and Rehydrate(getters).
func TestCPTScheduleModelProp(t *testing.T) {
	runCPTScheduleModel(t, nil)
}

// TestCPTScheduleModelPropCoverage: at rapid's default 100 checks the generator reaches schedules with one and with
// several cutoffs and every outcome of Revise (each refusal kind, no-op, change).
func TestCPTScheduleModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runCPTScheduleModel(t, cov)
	cov.require(t, []string{"ONE_CUTOFF", "MANY_CUTOFFS"},
		"ok:revise", "noop:revise", "refused:zone-empty", "refused:zone-invalid", "refused:no-cutoffs", "refused:duplicate")
}
