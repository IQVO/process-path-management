package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/application/usecases"
	"github.com/claudioed/process-path-management/internal/domain/cptschedule"
	"github.com/claudioed/process-path-management/internal/domain/processflow"
	"github.com/claudioed/process-path-management/internal/domain/processpath"
	"github.com/claudioed/process-path-management/internal/domain/shared"
)

var (
	propPathIDs = []shared.PathId{"A", "B", "C", "D"}
	propFlowIDs = []processflow.FlowId{"f1", "f2"}
	propSites   = []shared.SiteId{"s1", "s2"}
)

type propFlowStage struct {
	path shared.PathId
	kind processflow.ProcessType
}

type propFlowOracle struct {
	active bool
	name   string
	stages []propFlowStage
}

type propCutoffOracle struct {
	id    string
	paths []shared.PathId
}

type propScheduleOracle struct {
	zone    string
	cutoffs []propCutoffOracle
}

// propCatalogue drives the real use cases over local fakes and keeps an oracle of the catalogue: which paths are
// active, which flows are active and what they stage, which schedules exist and what they list, and the events
// each accepted command must publish.
type propCatalogue struct {
	ctx       context.Context
	now       time.Time
	paths     *fakeRepo
	flows     *fakeFlowRepo
	schedules *fakeCPTScheduleRepo
	pub       *fakePublisher

	define     *usecases.DefinePath
	revise     *usecases.RevisePath
	deactivate *usecases.DeactivatePath
	defFlow    *usecases.DefineProcessFlow
	retFlow    *usecases.RetireProcessFlow
	defSched   *usecases.DefineCPTSchedule

	pathActive map[shared.PathId]bool // exists => key present
	pathPrefix map[shared.PathId]string
	flowOr     map[processflow.FlowId]*propFlowOracle
	schedOr    map[shared.SiteId]propScheduleOracle
	events     []string
}

func newPropCatalogue() *propCatalogue {
	c := &propCatalogue{
		ctx: context.Background(), now: time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC),
		paths: newFakeRepo(), flows: newFakeFlowRepo(), schedules: newFakeCPTScheduleRepo(), pub: &fakePublisher{},
		pathActive: map[shared.PathId]bool{}, pathPrefix: map[shared.PathId]string{},
		flowOr: map[processflow.FlowId]*propFlowOracle{}, schedOr: map[shared.SiteId]propScheduleOracle{},
	}
	clock := &propClock{c: c}
	c.define = &usecases.DefinePath{Repo: c.paths, Publisher: c.pub, Clock: clock}
	c.revise = &usecases.RevisePath{Repo: c.paths, Publisher: c.pub, Clock: clock}
	c.deactivate = &usecases.DeactivatePath{Repo: c.paths, Publisher: c.pub, Clock: clock, CPTSchedules: c.schedules, Flows: c.flows}
	c.defFlow = &usecases.DefineProcessFlow{Repo: c.flows, ProcessPathRepo: c.paths, Publisher: c.pub, Clock: clock}
	c.retFlow = &usecases.RetireProcessFlow{Repo: c.flows, Publisher: c.pub, Clock: clock}
	c.defSched = &usecases.DefineCPTSchedule{Repo: c.schedules, ProcessPathRepo: c.paths, Publisher: c.pub, Clock: clock}
	return c
}

type propClock struct{ c *propCatalogue }

func (k *propClock) Now() time.Time { return k.c.now }

func (c *propCatalogue) tick(t *rapid.T) {
	c.now = c.now.Add(time.Duration(rapid.IntRange(1, 30).Draw(t, "minutes")) * time.Minute)
}

func (c *propCatalogue) expect(t *rapid.T, what string, err, want error) {
	t.Helper()
	if want == nil && err != nil || want != nil && !errors.Is(err, want) {
		t.Fatalf("%s: err = %v, want %v", what, err, want)
	}
}

func (c *propCatalogue) definePath(t *rapid.T) {
	c.tick(t)
	id := rapid.SampledFrom(propPathIDs).Draw(t, "id")
	prefix := rapid.SampledFrom([]string{"pick", "pack", ""}).Draw(t, "prefix")
	_, err := c.define.Execute(c.ctx, id, prefix, true, []shared.Capability{"pick"}, shared.DestinationLocationRoleUnset, 2*time.Hour, shared.Eligibility{}, shared.Intake{})
	_, exists := c.pathActive[id]
	var want error
	switch {
	case exists:
		want = usecases.ErrPathAlreadyExists
	case prefix == "":
		want = processpath.ErrEmptyMatchPrefix
	}
	c.expect(t, fmt.Sprintf("DefinePath(%s, %q)", id, prefix), err, want)
	if want == nil {
		c.pathActive[id], c.pathPrefix[id] = true, prefix
		c.events = append(c.events, "path-created")
	}
}

func (c *propCatalogue) revisePath(t *rapid.T) {
	c.tick(t)
	id := rapid.SampledFrom(propPathIDs).Draw(t, "id")
	prefix := rapid.SampledFrom([]string{"pick", "pack", ""}).Draw(t, "prefix")
	_, err := c.revise.Execute(c.ctx, id, prefix, []shared.Capability{"pick"}, 2*time.Hour, shared.Eligibility{}, nil)
	active, exists := c.pathActive[id]
	var want error
	switch {
	case !exists:
		want = usecases.ErrPathNotFound
	case !active:
		want = processpath.ErrPathDeactivated
	case prefix == "":
		want = processpath.ErrEmptyMatchPrefix
	}
	c.expect(t, fmt.Sprintf("RevisePath(%s, %q)", id, prefix), err, want)
	if want == nil && prefix != c.pathPrefix[id] {
		c.pathPrefix[id] = prefix
		c.events = append(c.events, "path-updated")
	}
}

// referencedBySchedule / inActiveFlow are the oracle's view of the two reasons a path cannot be deactivated.
func (c *propCatalogue) referencedBySchedule(id shared.PathId) bool {
	for _, s := range c.schedOr {
		for _, co := range s.cutoffs {
			if slices.Contains(co.paths, id) {
				return true
			}
		}
	}
	return false
}

func (c *propCatalogue) inActiveFlow(id shared.PathId) bool {
	for _, f := range c.flowOr {
		if f.active && slices.ContainsFunc(f.stages, func(s propFlowStage) bool { return s.path == id }) {
			return true
		}
	}
	return false
}

func (c *propCatalogue) deactivatePath(t *rapid.T) {
	c.tick(t)
	id := rapid.SampledFrom(propPathIDs).Draw(t, "id")
	err := c.deactivate.Execute(c.ctx, id)
	active, exists := c.pathActive[id]
	var want error
	switch {
	case !exists:
		want = usecases.ErrPathNotFound
	case !active:
		want = nil // idempotent
	case c.referencedBySchedule(id):
		want = usecases.ErrPathReferencedByCPTSchedule
	case c.inActiveFlow(id):
		want = usecases.ErrPathInActiveFlow
	}
	c.expect(t, fmt.Sprintf("DeactivatePath(%s)", id), err, want)
	if want == nil && exists && active {
		c.pathActive[id] = false
		c.events = append(c.events, "path-deactivated")
	}
}

func (c *propCatalogue) drawFlow(t *rapid.T) (string, []propFlowStage) {
	name := rapid.SampledFrom([]string{"outbound", "returns"}).Draw(t, "name")
	ids := rapid.SliceOfNDistinct(rapid.SampledFrom(propPathIDs), 1, 3, rapid.ID[shared.PathId]).Draw(t, "stagePaths")
	stages := make([]propFlowStage, len(ids))
	for i, id := range ids {
		stages[i] = propFlowStage{path: id, kind: rapid.SampledFrom([]processflow.ProcessType{"PICK", "PACK"}).Draw(t, "kind")}
	}
	return name, stages
}

func (c *propCatalogue) defineFlow(t *rapid.T) {
	c.tick(t)
	id := rapid.SampledFrom(propFlowIDs).Draw(t, "id")
	name, stages := c.drawFlow(t)
	if prev := c.flowOr[id]; prev != nil && rapid.Bool().Draw(t, "same") {
		name, stages = prev.name, prev.stages
	}
	real := make([]processflow.Stage, len(stages))
	for i, s := range stages {
		st, err := processflow.NewStage(s.path, s.kind)
		if err != nil {
			t.Fatal(err)
		}
		real[i] = st
	}
	_, created, err := c.defFlow.Execute(c.ctx, id, name, real)
	prev := c.flowOr[id]
	var want error
	switch {
	case prev != nil && !prev.active:
		want = processflow.ErrFlowRetired
	case slices.ContainsFunc(stages, func(s propFlowStage) bool { return !c.pathActive[s.path] }):
		want = usecases.ErrIneligibleStagePath
	}
	c.expect(t, fmt.Sprintf("DefineProcessFlow(%s)", id), err, want)
	if want != nil {
		return
	}
	switch {
	case prev == nil:
		c.flowOr[id] = &propFlowOracle{active: true, name: name, stages: stages}
		c.events = append(c.events, "flow-defined")
		if !created {
			t.Fatalf("first DefineProcessFlow(%s) reported created = false", id)
		}
	case prev.name != name || !slices.Equal(prev.stages, stages):
		prev.name, prev.stages = name, stages
		c.events = append(c.events, "flow-revised")
	}
	if created != (prev == nil) {
		t.Fatalf("DefineProcessFlow(%s) created = %v, want %v", id, created, prev == nil)
	}
}

func (c *propCatalogue) retireFlow(t *rapid.T) {
	c.tick(t)
	id := rapid.SampledFrom(propFlowIDs).Draw(t, "id")
	err := c.retFlow.Execute(c.ctx, id)
	prev := c.flowOr[id]
	var want error
	if prev == nil {
		want = usecases.ErrFlowNotFound
	}
	c.expect(t, fmt.Sprintf("RetireProcessFlow(%s)", id), err, want)
	if prev != nil && prev.active {
		prev.active = false
		c.events = append(c.events, "flow-retired")
	}
}

func (c *propCatalogue) defineSchedule(t *rapid.T) {
	c.tick(t)
	site := rapid.SampledFrom(propSites).Draw(t, "site")
	zone := rapid.SampledFrom([]string{"UTC", "America/Sao_Paulo"}).Draw(t, "zone")
	cutoffs := make([]propCutoffOracle, 0, 2)
	real := make([]cptschedule.Cutoff, 0, 2)
	for _, cptID := range []string{"c1", "c2"}[:rapid.IntRange(1, 2).Draw(t, "cutoffCount")] {
		paths := rapid.SliceOfNDistinct(rapid.SampledFrom(propPathIDs), 1, 3, rapid.ID[shared.PathId]).Draw(t, "paths")
		co, err := cptschedule.NewCutoff(cptID, "15:00", []cptschedule.Weekday{cptschedule.Monday}, "ground", paths)
		if err != nil {
			t.Fatal(err)
		}
		cutoffs, real = append(cutoffs, propCutoffOracle{id: cptID, paths: paths}), append(real, co)
	}
	next := propScheduleOracle{zone: zone, cutoffs: cutoffs}
	if prev, ok := c.schedOr[site]; ok && rapid.Bool().Draw(t, "same") {
		next = prev
		real = c.rebuildCutoffs(t, prev)
	}
	_, err := c.defSched.Execute(c.ctx, site, next.zone, real)
	var want error
	for _, co := range next.cutoffs {
		if slices.ContainsFunc(co.paths, func(id shared.PathId) bool { return !c.pathActive[id] }) {
			want = usecases.ErrIneligiblePathId
		}
	}
	c.expect(t, fmt.Sprintf("DefineCPTSchedule(%s)", site), err, want)
	if want != nil {
		return
	}
	if prev, ok := c.schedOr[site]; !ok || !reflect.DeepEqual(prev, next) {
		c.events = append(c.events, "schedule-changed")
	}
	c.schedOr[site] = next
}

func (c *propCatalogue) rebuildCutoffs(t *rapid.T, s propScheduleOracle) []cptschedule.Cutoff {
	out := make([]cptschedule.Cutoff, 0, len(s.cutoffs))
	for _, co := range s.cutoffs {
		built, err := cptschedule.NewCutoff(co.id, "15:00", []cptschedule.Weekday{cptschedule.Monday}, "ground", co.paths)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, built)
	}
	return out
}

func propEventKind(e shared.DomainEvent) string {
	switch e.(type) {
	case shared.ProcessPathCreated:
		return "path-created"
	case shared.ProcessPathUpdated:
		return "path-updated"
	case shared.ProcessPathDeactivated:
		return "path-deactivated"
	case processflow.ProcessFlowDefined:
		return "flow-defined"
	case processflow.ProcessFlowRevised:
		return "flow-revised"
	case processflow.ProcessFlowRetired:
		return "flow-retired"
	case cptschedule.CPTScheduleChanged:
		return "schedule-changed"
	}
	return fmt.Sprintf("%T", e)
}

// check holds after every command: the stores agree with the oracle, exactly the oracle's events were published, and
// the referential rule holds in the stored state itself: no active flow stages, and no schedule lists, a path that is
// missing or deactivated.
func (c *propCatalogue) check(t *rapid.T) {
	got := make([]string, 0, len(c.pub.events))
	for _, e := range c.pub.events {
		got = append(got, propEventKind(e))
	}
	if !slices.Equal(got, c.events) {
		t.Fatalf("published %v, want %v", got, c.events)
	}
	for _, id := range propPathIDs {
		p, _ := c.paths.FindByID(c.ctx, id)
		active, exists := c.pathActive[id]
		if (p != nil) != exists || p != nil && (p.IsActive() != active || p.MatchPrefix() != c.pathPrefix[id]) {
			t.Fatalf("path %s = %+v, oracle exists=%v active=%v prefix=%q", id, p, exists, active, c.pathPrefix[id])
		}
	}
	for _, id := range propFlowIDs {
		f, _ := c.flows.FindByID(c.ctx, id)
		c.checkFlow(t, id, f)
	}
	for _, site := range propSites {
		s, _ := c.schedules.FindBySiteID(c.ctx, site)
		c.checkSchedule(t, site, s)
	}
}

func (c *propCatalogue) pathIsActive(id shared.PathId) bool {
	p, _ := c.paths.FindByID(c.ctx, id)
	return p != nil && p.IsActive()
}

func (c *propCatalogue) checkFlow(t *rapid.T, id processflow.FlowId, f *processflow.ProcessFlow) {
	want := c.flowOr[id]
	if (f != nil) != (want != nil) {
		t.Fatalf("flow %s stored = %v, oracle = %v", id, f != nil, want != nil)
	}
	if f == nil {
		return
	}
	if f.IsActive() != want.active || f.Name() != want.name || len(f.Stages()) != len(want.stages) {
		t.Fatalf("flow %s = %q active %v %d stages, oracle = %+v", id, f.Name(), f.IsActive(), len(f.Stages()), want)
	}
	if !f.IsActive() {
		return
	}
	for _, p := range f.StagePathIds() {
		if !c.pathIsActive(p) {
			t.Fatalf("active flow %s stages path %s which is missing or deactivated", id, p)
		}
	}
}

func (c *propCatalogue) checkSchedule(t *rapid.T, site shared.SiteId, s *cptschedule.CPTSchedule) {
	want, ok := c.schedOr[site]
	if (s != nil) != ok {
		t.Fatalf("schedule %s stored = %v, oracle = %v", site, s != nil, ok)
	}
	if s == nil {
		return
	}
	if s.Timezone() != want.zone || len(s.Cutoffs()) != len(want.cutoffs) {
		t.Fatalf("schedule %s = %q %d cutoffs, oracle = %+v", site, s.Timezone(), len(s.Cutoffs()), want)
	}
	for _, p := range s.AllEligiblePathIds() {
		if !c.pathIsActive(p) {
			t.Fatalf("schedule %s lists path %s which is missing or deactivated", site, p)
		}
	}
}

// TestCatalogueFollowsItsModel runs random sequences of path, flow and schedule commands through the real use cases and
// checks every outcome and published event against an oracle, plus the cross-aggregate rule that nothing live ever
// refers to a path that is missing or deactivated.
func TestCatalogueFollowsItsModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := newPropCatalogue()
		t.Repeat(map[string]func(*rapid.T){
			"definePath": c.definePath, "revisePath": c.revisePath, "deactivatePath": c.deactivatePath,
			"defineFlow": c.defineFlow, "retireFlow": c.retireFlow, "defineSchedule": c.defineSchedule,
			"": c.check,
		})
	})
}
