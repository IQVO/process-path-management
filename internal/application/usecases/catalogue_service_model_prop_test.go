package usecases_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/process-path-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/process-path-management/internal/adapters/outbound/memory"
	"github.com/claudioed/process-path-management/internal/application/usecases"
	"github.com/claudioed/process-path-management/internal/domain/cptschedule"
	"github.com/claudioed/process-path-management/internal/domain/processflow"
	"github.com/claudioed/process-path-management/internal/domain/processpath"
	"github.com/claudioed/process-path-management/internal/domain/shared"
)

// The application-layer model test (STANDARD section 2.8): random sequences of the six catalogue write use cases
// run over the in-memory adapters (memory.ProcessPathRepo / ProcessFlowRepo / CPTScheduleRepo, no unit of work,
// local fakes only: this service never calls a sibling). Every published domain event goes through the real
// kafka.Encode and back through cloudevents.Decode, so the model checks the wire: CloudEvents type, subject, time,
// count and the payload fields it predicts. A `retry` action re-sends the previous command with the same arguments:
// the PUT-shaped commands (revise, deactivate, define flow, retire, define schedule) are idempotent by method, so a
// retry must give the same answer and publish nothing. (The POST Idempotency-Key middleware is bound to
// *pgxpool.Pool, so it cannot run over in-memory adapters; its replay classes have integration tests.)

var (
	svcPathIDs = []shared.PathId{"A", "B", "C", "D"}
	svcFlowIDs = []processflow.FlowId{"f1", "f2"}
	svcSites   = []shared.SiteId{"s1", "s2"}
	svcKinds   = []processflow.ProcessType{processflow.ProcessTypePick, processflow.ProcessTypePack, processflow.ProcessTypeSlam}
)

type svcPath struct {
	active bool
	prefix string
	cycle  time.Duration
	intake []string
}

type svcStage struct {
	path shared.PathId
	kind processflow.ProcessType
}

type svcFlow struct {
	active  bool
	name    string
	stages  []svcStage
	version int
}

type svcCut struct {
	id    string
	paths []shared.PathId
}

type svcSchedule struct {
	zone string
	cuts []svcCut
}

// svcEvent is one published event as read back from the wire, or as the model predicts it.
type svcEvent struct {
	Type    string
	Subject string
	At      int64
	Detail  string
}

// svcWire is the publisher double: every event is encoded with the real integration encoder and decoded again.
type svcWire struct {
	t      *rapid.T
	n      int
	events []svcEvent
	ids    map[string]bool
}

func (w *svcWire) Publish(_ context.Context, e shared.DomainEvent) error {
	w.n++
	enc, err := kafka.Encode(e, fmt.Sprintf("00000000-0000-4000-8000-%012d", w.n))
	if err != nil {
		w.t.Fatalf("Encode(%T) = %v", e, err)
	}
	ev, err := cloudevents.Decode(enc.Value)
	if err != nil {
		w.t.Fatalf("Decode(Encode(%T)) = %v", e, err)
	}
	if w.ids[ev.ID()] || enc.Key != ev.Subject() || enc.EventType != ev.Type() {
		w.t.Fatalf("event %s: duplicate id or key %q / type %q disagree with the envelope %s", ev.ID(), enc.Key, enc.EventType, ev)
	}
	w.ids[ev.ID()] = true
	w.events = append(w.events, svcEvent{Type: ev.Type(), Subject: ev.Subject(), At: ev.Time().UnixNano(), Detail: svcDetail(w.t, ev.Type(), ev.Data())})
	return nil
}

// svcDetail renders the payload fields the model predicts, from the decoded wire data.
func svcDetail(t *rapid.T, typ string, data []byte) string {
	switch typ {
	case cloudevents.TypeProcessPathCreated, cloudevents.TypeProcessPathUpdated, cloudevents.TypeProcessPathDeactivated:
		var d kafka.ProcessPathData
		svcUnmarshal(t, data, &d)
		intake := "-"
		if d.Intake != nil {
			intake = strings.Join(*d.Intake, "+")
		}
		return fmt.Sprintf("%s prefix=%s cycle=%s intake=%s", d.PathId, d.MatchPrefix, d.CycleTimeP95, intake)
	case cloudevents.TypeProcessFlowDefined, cloudevents.TypeProcessFlowRevised, cloudevents.TypeProcessFlowRetired:
		var d kafka.ProcessFlowData
		svcUnmarshal(t, data, &d)
		stages := make([]string, len(d.Stages))
		for i, s := range d.Stages {
			stages[i] = s.PathId + ":" + s.ProcessType
		}
		return fmt.Sprintf("%s %s v%d %s %s", d.FlowId, d.Name, d.Version, d.Status, strings.Join(stages, ","))
	case cloudevents.TypeCPTScheduleChanged:
		var d kafka.CPTScheduleData
		svcUnmarshal(t, data, &d)
		cuts := make([]string, len(d.Cutoffs))
		for i, c := range d.Cutoffs {
			cuts[i] = c.CptId + ":" + strings.Join(c.EligiblePathIds, "+")
		}
		return fmt.Sprintf("%s %s %s", d.SiteId, d.Timezone, strings.Join(cuts, ","))
	}
	t.Fatalf("unexpected CloudEvents type %q", typ)
	return ""
}

func svcUnmarshal(t *rapid.T, data []byte, into any) {
	if err := json.Unmarshal(data, into); err != nil {
		t.Fatalf("event data %s: %v", data, err)
	}
}

type svcHarness struct {
	cov *modelCoverage
	ctx context.Context
	now time.Time

	pathRepo  *memory.ProcessPathRepo
	flowRepo  *memory.ProcessFlowRepo
	schedRepo *memory.CPTScheduleRepo
	wire      *svcWire

	define     *usecases.DefinePath
	revise     *usecases.RevisePath
	deactivate *usecases.DeactivatePath
	defFlow    *usecases.DefineProcessFlow
	retFlow    *usecases.RetireProcessFlow
	defSched   *usecases.DefineCPTSchedule

	// the model
	paths  map[shared.PathId]*svcPath
	flows  map[processflow.FlowId]*svcFlow
	scheds map[shared.SiteId]*svcSchedule
	events []svcEvent

	last func(*rapid.T) // re-sends the previous command (nil before the first one)
}

func (h *svcHarness) Now() time.Time { return h.now }

func newSvcHarness(t *rapid.T, cov *modelCoverage) *svcHarness {
	h := &svcHarness{
		cov: cov, ctx: context.Background(), now: time.Date(2026, 10, 1, 8, 0, 0, 123456789, time.UTC),
		pathRepo: memory.NewProcessPathRepo(), flowRepo: memory.NewProcessFlowRepo(), schedRepo: memory.NewCPTScheduleRepo(),
		wire:  &svcWire{t: t, ids: map[string]bool{}},
		paths: map[shared.PathId]*svcPath{}, flows: map[processflow.FlowId]*svcFlow{}, scheds: map[shared.SiteId]*svcSchedule{},
	}
	h.define = &usecases.DefinePath{Repo: h.pathRepo, Publisher: h.wire, Clock: h}
	h.revise = &usecases.RevisePath{Repo: h.pathRepo, Publisher: h.wire, Clock: h}
	h.deactivate = &usecases.DeactivatePath{Repo: h.pathRepo, Publisher: h.wire, Clock: h, CPTSchedules: h.schedRepo, Flows: h.flowRepo}
	h.defFlow = &usecases.DefineProcessFlow{Repo: h.flowRepo, ProcessPathRepo: h.pathRepo, Publisher: h.wire, Clock: h}
	h.retFlow = &usecases.RetireProcessFlow{Repo: h.flowRepo, Publisher: h.wire, Clock: h}
	h.defSched = &usecases.DefineCPTSchedule{Repo: h.schedRepo, ProcessPathRepo: h.pathRepo, Publisher: h.wire, Clock: h}
	return h
}

func (h *svcHarness) tick(t *rapid.T) {
	h.now = h.now.Add(time.Duration(rapid.IntRange(1, 3).Draw(t, "ticks")) * (time.Minute + 789*time.Nanosecond))
}

func (h *svcHarness) emit(typ, subject, detail string) {
	h.events = append(h.events, svcEvent{Type: typ, Subject: subject, At: h.now.UnixNano(), Detail: detail})
}

// outcome checks a command's error against the model's prediction and records the outcome label.
func (h *svcHarness) outcome(t *rapid.T, label string, err, want error) {
	t.Helper()
	switch {
	case want != nil && !errors.Is(err, want):
		t.Fatalf("%s: err = %v, want %v", label, err, want)
	case want == nil && err != nil:
		t.Fatalf("%s: err = %v, want success", label, err)
	}
	h.cov.hit(label)
}

func (h *svcHarness) pathActive(id shared.PathId) bool {
	p := h.paths[id]
	return p != nil && p.active
}

func svcPathDetail(id shared.PathId, p *svcPath) string {
	return fmt.Sprintf("%s prefix=%s cycle=%s intake=%s", id, p.prefix, p.cycle, strings.Join(p.intake, "+"))
}

// ---- process paths ----

func (h *svcHarness) definePath(t *rapid.T) {
	id := rapid.SampledFrom(svcPathIDs).Draw(t, "pathId")
	prefix := rapid.SampledFrom([]string{"pick", "pack", "pick", "", "PICK"}).Draw(t, "prefix")
	cycle := rapid.SampledFrom([]time.Duration{time.Hour, 2 * time.Hour}).Draw(t, "cycle")
	h.last = func(t *rapid.T) { h.doDefinePath(t, "retry:", id, prefix, cycle) }
	h.doDefinePath(t, "", id, prefix, cycle)
}

func (h *svcHarness) doDefinePath(t *rapid.T, tag string, id shared.PathId, prefix string, cycle time.Duration) {
	h.tick(t)
	p, err := h.define.Execute(h.ctx, id, prefix, true, []shared.Capability{"pick"}, shared.DestinationLocationRoleUnset, cycle, shared.Eligibility{}, shared.Intake{})
	switch {
	case h.paths[id] != nil:
		h.outcome(t, tag+"refused:definePath:exists", err, usecases.ErrPathAlreadyExists)
	case prefix == "":
		h.outcome(t, tag+"refused:definePath:invalid", err, processpath.ErrEmptyMatchPrefix)
	case prefix != "pick" && prefix != "pack":
		h.outcome(t, tag+"refused:definePath:invalid", err, processpath.ErrMatchPrefixNotLowercase)
	default:
		h.outcome(t, tag+"ok:definePath", err, nil)
		if p == nil || p.ID() != id || !p.IsActive() {
			t.Fatalf("DefinePath(%s) returned %+v", id, p)
		}
		h.paths[id] = &svcPath{active: true, prefix: prefix, cycle: cycle}
		h.emit(cloudevents.TypeProcessPathCreated, string(id), svcPathDetail(id, h.paths[id]))
	}
}

func (h *svcHarness) revisePath(t *rapid.T) {
	id := rapid.SampledFrom(svcPathIDs).Draw(t, "pathId")
	prefix := rapid.SampledFrom([]string{"pick", "pack", "pick", ""}).Draw(t, "prefix")
	cycle := rapid.SampledFrom([]time.Duration{time.Hour, 2 * time.Hour}).Draw(t, "cycle")
	var intake []string
	if rapid.Bool().Draw(t, "setIntake") {
		intake = rapid.SliceOfNDistinct(rapid.SampledFrom([]string{"CUSTOMER_ORDER", "REPLENISHMENT"}), 0, 2, rapid.ID[string]).Draw(t, "intake")
		sort.Strings(intake)
		intake = append([]string{}, intake...) // non-nil: "set the intake", maybe to the empty set
	}
	h.last = func(t *rapid.T) { h.doRevisePath(t, "retry:", id, prefix, cycle, intake) }
	h.doRevisePath(t, "", id, prefix, cycle, intake)
}

func (h *svcHarness) doRevisePath(t *rapid.T, tag string, id shared.PathId, prefix string, cycle time.Duration, intake []string) {
	h.tick(t)
	var arg *shared.Intake
	if intake != nil {
		in, err := shared.ParseIntake(intake)
		if err != nil {
			t.Fatal(err)
		}
		arg = &in
	}
	_, err := h.revise.Execute(h.ctx, id, prefix, []shared.Capability{"pick"}, cycle, shared.Eligibility{}, arg)
	m := h.paths[id]
	switch {
	case m == nil:
		h.outcome(t, tag+"refused:revisePath:notfound", err, usecases.ErrPathNotFound)
		return
	case !m.active:
		h.outcome(t, tag+"refused:revisePath:deactivated", err, processpath.ErrPathDeactivated)
		return
	case prefix == "":
		h.outcome(t, tag+"refused:revisePath:invalid", err, processpath.ErrEmptyMatchPrefix)
		return
	}
	next := &svcPath{active: true, prefix: prefix, cycle: cycle, intake: m.intake}
	if intake != nil {
		next.intake = slices.Clone(intake)
	}
	if next.prefix == m.prefix && next.cycle == m.cycle && slices.Equal(next.intake, m.intake) {
		h.outcome(t, tag+"noop:revisePath", err, nil)
		return
	}
	h.outcome(t, tag+"ok:revisePath", err, nil)
	h.paths[id] = next
	h.emit(cloudevents.TypeProcessPathUpdated, string(id), svcPathDetail(id, next))
}

func (h *svcHarness) referencedBySchedule(id shared.PathId) bool {
	for _, s := range h.scheds {
		for _, c := range s.cuts {
			if slices.Contains(c.paths, id) {
				return true
			}
		}
	}
	return false
}

func (h *svcHarness) inActiveFlow(id shared.PathId) bool {
	for _, f := range h.flows {
		if f.active && slices.ContainsFunc(f.stages, func(s svcStage) bool { return s.path == id }) {
			return true
		}
	}
	return false
}

func (h *svcHarness) deactivatePath(t *rapid.T) {
	id := rapid.SampledFrom(svcPathIDs).Draw(t, "pathId")
	h.last = func(t *rapid.T) { h.doDeactivatePath(t, "retry:", id) }
	h.doDeactivatePath(t, "", id)
}

func (h *svcHarness) doDeactivatePath(t *rapid.T, tag string, id shared.PathId) {
	h.tick(t)
	err := h.deactivate.Execute(h.ctx, id)
	m := h.paths[id]
	switch {
	case m == nil:
		h.outcome(t, tag+"refused:deactivatePath:notfound", err, usecases.ErrPathNotFound)
	case !m.active:
		h.outcome(t, tag+"noop:deactivatePath", err, nil)
	case h.referencedBySchedule(id):
		h.outcome(t, tag+"refused:deactivatePath:schedule", err, usecases.ErrPathReferencedByCPTSchedule)
	case h.inActiveFlow(id):
		h.outcome(t, tag+"refused:deactivatePath:flow", err, usecases.ErrPathInActiveFlow)
	default:
		h.outcome(t, tag+"ok:deactivatePath", err, nil)
		m.active = false
		h.emit(cloudevents.TypeProcessPathDeactivated, string(id), fmt.Sprintf("%s prefix= cycle= intake=-", id))
	}
}

// ---- process flows ----

func (h *svcHarness) defineFlow(t *rapid.T) {
	id := rapid.SampledFrom(svcFlowIDs).Draw(t, "flowId")
	name := rapid.SampledFrom([]string{"outbound", "returns", "outbound", ""}).Draw(t, "name")
	paths := rapid.SliceOfNDistinct(rapid.SampledFrom(svcPathIDs), 1, 3, rapid.ID[shared.PathId]).Draw(t, "stagePaths")
	stages := make([]svcStage, len(paths))
	for i, p := range paths {
		stages[i] = svcStage{path: p, kind: rapid.SampledFrom(svcKinds).Draw(t, "kind")}
	}
	if prev := h.flows[id]; prev != nil && rapid.IntRange(0, 2).Draw(t, "same") == 0 {
		name, stages = prev.name, slices.Clone(prev.stages)
	}
	h.last = func(t *rapid.T) { h.doDefineFlow(t, "retry:", id, name, stages) }
	h.doDefineFlow(t, "", id, name, stages)
}

func svcFlowDetail(id processflow.FlowId, f *svcFlow) string {
	stages := make([]string, len(f.stages))
	for i, s := range f.stages {
		stages[i] = string(s.path) + ":" + string(s.kind)
	}
	status := processflow.StatusActive
	if !f.active {
		status = processflow.StatusRetired
	}
	return fmt.Sprintf("%s %s v%d %s %s", id, f.name, f.version, status, strings.Join(stages, ","))
}

func (h *svcHarness) doDefineFlow(t *rapid.T, tag string, id processflow.FlowId, name string, stages []svcStage) {
	h.tick(t)
	real := make([]processflow.Stage, len(stages))
	for i, s := range stages {
		st, err := processflow.NewStage(s.path, s.kind)
		if err != nil {
			t.Fatal(err)
		}
		real[i] = st
	}
	flow, created, err := h.defFlow.Execute(h.ctx, id, name, real)
	prev := h.flows[id]
	switch {
	case name == "":
		h.outcome(t, tag+"refused:defineFlow:invalid", err, processflow.ErrEmptyName)
		return
	case prev != nil && !prev.active:
		h.outcome(t, tag+"refused:defineFlow:retired", err, processflow.ErrFlowRetired)
		return
	case slices.ContainsFunc(stages, func(s svcStage) bool { return !h.pathActive(s.path) }):
		h.outcome(t, tag+"refused:defineFlow:ineligible", err, usecases.ErrIneligibleStagePath)
		return
	}
	if created != (prev == nil) || flow == nil || flow.ID() != id {
		t.Fatalf("DefineProcessFlow(%s) = %v, created %v; model has the flow: %v", id, flow, created, prev != nil)
	}
	switch {
	case prev == nil:
		h.outcome(t, tag+"ok:defineFlow:created", err, nil)
		h.flows[id] = &svcFlow{active: true, name: name, stages: stages, version: 1}
		h.emit(cloudevents.TypeProcessFlowDefined, string(id), svcFlowDetail(id, h.flows[id]))
	case prev.name == name && slices.Equal(prev.stages, stages):
		h.outcome(t, tag+"noop:defineFlow", err, nil)
	default:
		h.outcome(t, tag+"ok:defineFlow:revised", err, nil)
		prev.name, prev.stages, prev.version = name, stages, prev.version+1
		h.emit(cloudevents.TypeProcessFlowRevised, string(id), svcFlowDetail(id, prev))
	}
	if flow.Version() != h.flows[id].version {
		t.Fatalf("DefineProcessFlow(%s) returned version %d, model %d", id, flow.Version(), h.flows[id].version)
	}
}

func (h *svcHarness) retireFlow(t *rapid.T) {
	id := rapid.SampledFrom(svcFlowIDs).Draw(t, "flowId")
	h.last = func(t *rapid.T) { h.doRetireFlow(t, "retry:", id) }
	h.doRetireFlow(t, "", id)
}

func (h *svcHarness) doRetireFlow(t *rapid.T, tag string, id processflow.FlowId) {
	h.tick(t)
	err := h.retFlow.Execute(h.ctx, id)
	prev := h.flows[id]
	switch {
	case prev == nil:
		h.outcome(t, tag+"refused:retireFlow:notfound", err, usecases.ErrFlowNotFound)
	case !prev.active:
		h.outcome(t, tag+"noop:retireFlow", err, nil)
	default:
		h.outcome(t, tag+"ok:retireFlow", err, nil)
		prev.active, prev.version = false, prev.version+1
		h.emit(cloudevents.TypeProcessFlowRetired, string(id), svcFlowDetail(id, prev))
	}
}

// ---- CPT schedules ----

func (h *svcHarness) defineSchedule(t *rapid.T) {
	site := rapid.SampledFrom(svcSites).Draw(t, "site")
	zone := rapid.SampledFrom([]string{"UTC", "America/Sao_Paulo", "UTC", "Mars/Olympus"}).Draw(t, "zone")
	ids := []string{"c1", "c2"}[:rapid.IntRange(1, 2).Draw(t, "cutoffCount")]
	if rapid.IntRange(0, 5).Draw(t, "dupCutoff") == 0 {
		ids = []string{"c1", "c1"}
	}
	cuts := make([]svcCut, len(ids))
	for i, id := range ids {
		cuts[i] = svcCut{id: id, paths: rapid.SliceOfNDistinct(rapid.SampledFrom(svcPathIDs), 1, 2, rapid.ID[shared.PathId]).Draw(t, "paths")}
	}
	if prev := h.scheds[site]; prev != nil && rapid.IntRange(0, 2).Draw(t, "same") == 0 {
		zone, cuts = prev.zone, slices.Clone(prev.cuts)
	}
	h.last = func(t *rapid.T) { h.doDefineSchedule(t, "retry:", site, zone, cuts) }
	h.doDefineSchedule(t, "", site, zone, cuts)
}

// listsInactivePath reports whether any cutoff lists a path the model holds as missing or deactivated.
func (h *svcHarness) listsInactivePath(cuts []svcCut) bool {
	for _, c := range cuts {
		for _, p := range c.paths {
			if !h.pathActive(p) {
				return true
			}
		}
	}
	return false
}

func svcScheduleDetail(site shared.SiteId, s *svcSchedule) string {
	cuts := make([]string, len(s.cuts))
	for i, c := range s.cuts {
		ps := make([]string, len(c.paths))
		for j, p := range c.paths {
			ps[j] = string(p)
		}
		cuts[i] = c.id + ":" + strings.Join(ps, "+")
	}
	return fmt.Sprintf("%s %s %s", site, s.zone, strings.Join(cuts, ","))
}

func (h *svcHarness) doDefineSchedule(t *rapid.T, tag string, site shared.SiteId, zone string, cuts []svcCut) {
	h.tick(t)
	real := make([]cptschedule.Cutoff, len(cuts))
	for i, c := range cuts {
		co, err := cptschedule.NewCutoff(c.id, "15:00", []cptschedule.Weekday{cptschedule.Monday}, "ground", c.paths)
		if err != nil {
			t.Fatal(err)
		}
		real[i] = co
	}
	s, err := h.defSched.Execute(h.ctx, site, zone, real)
	prev := h.scheds[site]
	next := &svcSchedule{zone: zone, cuts: cuts}
	switch {
	case h.listsInactivePath(cuts):
		h.outcome(t, tag+"refused:defineSchedule:ineligible", err, usecases.ErrIneligiblePathId)
		return
	case zone == "Mars/Olympus":
		h.outcome(t, tag+"refused:defineSchedule:invalid", err, cptschedule.ErrInvalidTimezone)
		return
	case len(cuts) == 2 && cuts[0].id == cuts[1].id:
		h.outcome(t, tag+"refused:defineSchedule:invalid", err, cptschedule.ErrDuplicateCptId)
		return
	}
	if s == nil || s.SiteId() != site {
		t.Fatalf("DefineCPTSchedule(%s) returned %v", site, s)
	}
	switch {
	case prev == nil:
		h.outcome(t, tag+"ok:defineSchedule:created", err, nil)
	case reflect.DeepEqual(prev, next):
		h.outcome(t, tag+"noop:defineSchedule", err, nil)
		return
	default:
		h.outcome(t, tag+"ok:defineSchedule:revised", err, nil)
	}
	h.scheds[site] = next
	h.emit(cloudevents.TypeCPTScheduleChanged, string(site), svcScheduleDetail(site, next))
}

// retry re-sends the previous command, unchanged; the model predicts the answer from the state the first send left.
func (h *svcHarness) retry(t *rapid.T) {
	if h.last == nil {
		h.definePath(t)
		return
	}
	h.last(t)
}

// ---- invariant ----

// check holds after every command: the wire carries exactly the model's events (type, subject, time, payload, in
// order), every store equals the model, and nothing live refers to a path that is missing or deactivated.
func (h *svcHarness) check(t *rapid.T) {
	if !slices.Equal(h.wire.events, h.events) {
		t.Fatalf("published %+v\nmodel %+v", h.wire.events, h.events)
	}
	for _, id := range svcPathIDs {
		h.checkPath(t, id)
	}
	for _, id := range svcFlowIDs {
		h.checkFlow(t, id)
	}
	for _, site := range svcSites {
		h.checkSchedule(t, site)
	}
}

func (h *svcHarness) checkPath(t *rapid.T, id shared.PathId) {
	p, err := h.pathRepo.FindByID(h.ctx, id)
	m := h.paths[id]
	if err != nil || (p == nil) != (m == nil) {
		t.Fatalf("path %s stored = %v (%v), model = %+v", id, p, err, m)
	}
	if p == nil {
		return
	}
	got := svcPath{active: p.IsActive(), prefix: p.MatchPrefix(), cycle: p.CycleTimeP95(), intake: p.Intake().Strings()}
	want := *m
	if len(got.intake) == 0 {
		got.intake = nil
	}
	if len(want.intake) == 0 {
		want.intake = nil
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("path %s = %+v, model = %+v", id, got, want)
	}
}

func (h *svcHarness) checkFlow(t *rapid.T, id processflow.FlowId) {
	f, err := h.flowRepo.FindByID(h.ctx, id)
	m := h.flows[id]
	if err != nil || (f == nil) != (m == nil) {
		t.Fatalf("flow %s stored = %v (%v), model = %+v", id, f, err, m)
	}
	if f == nil {
		return
	}
	got := svcFlow{active: f.IsActive(), name: f.Name(), version: f.Version()}
	for _, s := range f.Stages() {
		got.stages = append(got.stages, svcStage{path: s.PathId(), kind: s.ProcessType()})
	}
	if !reflect.DeepEqual(got, *m) {
		t.Fatalf("flow %s = %+v, model = %+v", id, got, *m)
	}
	if m.active && slices.ContainsFunc(m.stages, func(s svcStage) bool { return !h.pathActive(s.path) }) {
		t.Fatalf("active flow %s stages a path that is missing or deactivated: %+v", id, m.stages)
	}
}

func (h *svcHarness) checkSchedule(t *rapid.T, site shared.SiteId) {
	s, err := h.schedRepo.FindBySiteID(h.ctx, site)
	m := h.scheds[site]
	if err != nil || (s == nil) != (m == nil) {
		t.Fatalf("schedule %s stored = %v (%v), model = %+v", site, s, err, m)
	}
	if s == nil {
		return
	}
	got := svcSchedule{zone: s.Timezone()}
	for _, c := range s.Cutoffs() {
		got.cuts = append(got.cuts, svcCut{id: c.CptId(), paths: c.EligiblePathIds()})
	}
	if !reflect.DeepEqual(got, *m) {
		t.Fatalf("schedule %s = %+v, model = %+v", site, got, *m)
	}
	for _, c := range m.cuts {
		if slices.ContainsFunc(c.paths, func(p shared.PathId) bool { return !h.pathActive(p) }) {
			t.Fatalf("schedule %s lists a path that is missing or deactivated: %+v", site, c)
		}
	}
}

func (h *svcHarness) state() string {
	active := 0
	for _, p := range h.paths {
		if p.active {
			active++
		}
	}
	return fmt.Sprintf("paths:%d/%d", active, len(h.paths))
}

func runCatalogueService(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newSvcHarness(t, cov)
		// definePath, defineSchedule and retry twice: the other commands mostly need defined paths to get past their
		// not-found refusals, and schedule revisions and idempotent retries are the rarest outcomes.
		cov.repeat(t, map[string]func(*rapid.T){
			"definePath": h.definePath, "definePathAgain": h.definePath, "revisePath": h.revisePath,
			"deactivatePath": h.deactivatePath, "defineFlow": h.defineFlow, "retireFlow": h.retireFlow,
			"defineSchedule": h.defineSchedule, "defineScheduleAgain": h.defineSchedule, "retry": h.retry, "retryAgain": h.retry,
		}, h.check, h.state)
	})
}

// TestCatalogueServiceModelProp runs random sequences of the six write use cases (plus retries of the previous
// command) over the in-memory adapters and checks every answer, the stores and the CloudEvents on the wire against
// the model, plus the cross-aggregate rule that nothing live refers to a missing or deactivated path.
func TestCatalogueServiceModelProp(t *testing.T) {
	runCatalogueService(t, nil)
}

// TestCatalogueServiceModelPropCoverage: the generator reaches every outcome of every use case, including the
// idempotent retries. Three rapid.Check runs are pooled into one count (about 30 outcomes are required).
func TestCatalogueServiceModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	for range 3 {
		runCatalogueService(t, cov)
	}
	t.Logf("outcomes %v", cov.outcomes)
	cov.require(t, []string{"paths:0/0", "paths:4/4"},
		"ok:definePath", "refused:definePath:exists", "refused:definePath:invalid",
		"ok:revisePath", "noop:revisePath", "refused:revisePath:notfound", "refused:revisePath:deactivated", "refused:revisePath:invalid",
		"ok:deactivatePath", "noop:deactivatePath", "refused:deactivatePath:notfound", "refused:deactivatePath:schedule", "refused:deactivatePath:flow",
		"ok:defineFlow:created", "ok:defineFlow:revised", "noop:defineFlow", "refused:defineFlow:invalid", "refused:defineFlow:retired", "refused:defineFlow:ineligible",
		"ok:retireFlow", "noop:retireFlow", "refused:retireFlow:notfound",
		"ok:defineSchedule:created", "ok:defineSchedule:revised", "noop:defineSchedule", "refused:defineSchedule:ineligible", "refused:defineSchedule:invalid",
		"retry:refused:definePath:exists", "retry:noop:revisePath", "retry:noop:deactivatePath", "retry:noop:defineFlow", "retry:noop:retireFlow", "retry:noop:defineSchedule")
}
