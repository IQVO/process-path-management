package processflow_test

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/domain/processflow"
	"github.com/claudioed/process-path-management/internal/domain/shared"
)

// The model-based test of the ProcessFlow aggregate (STANDARD section 2). The model is the name, an ordered
// list of (path, type) pairs, a retired flag, a version counter and two instants; it never calls validate or
// stagesEqual. Every Revise is the NEXT VALID definition with at most one injected fault whose kind names the
// refusal the model expects. A retired flow refuses every Revise first, whatever its content.

type mbFlowFault string

const (
	mbFlowNoFault    mbFlowFault = ""
	mbFlowEmptyName  mbFlowFault = "name"
	mbFlowNoStages   mbFlowFault = "no-stages"
	mbFlowEmptyStage mbFlowFault = "empty-stage"
	mbFlowDuplicate  mbFlowFault = "duplicate"
)

var mbFlowFaultErr = map[mbFlowFault]error{
	mbFlowEmptyName: processflow.ErrEmptyName, mbFlowNoStages: processflow.ErrNoStages,
	mbFlowEmptyStage: processflow.ErrEmptyStagePathId, mbFlowDuplicate: processflow.ErrDuplicateStagePath,
}

// mbStage is the model's copy of one stage; the zero value is the empty stage a caller can pass.
type mbStage struct {
	Path shared.PathId
	Kind processflow.ProcessType
}

// mbFlowView is everything a reader can observe of a ProcessFlow, as plain values.
type mbFlowView struct {
	ID       processflow.FlowId
	Name     string
	Stages   []mbStage
	PathIDs  []shared.PathId
	Status   processflow.Status
	Active   bool
	Created  int64
	Updated  int64
	Version  int
	Snapshot processflow.State
}

var (
	mbFlowNames = []string{"outbound", "returns", "x"}
	mbFlowPaths = []shared.PathId{"PICK", "REBIN", "PACK", "SLAM", "DOCK"}
	mbFlowKinds = processflow.ProcessTypes()
)

func mbStagesOf(ss []processflow.Stage) []mbStage {
	out := make([]mbStage, 0, len(ss))
	for _, s := range ss {
		out = append(out, mbStage{Path: s.PathId(), Kind: s.ProcessType()})
	}
	return out
}

func mbFlowViewOf(f *processflow.ProcessFlow) mbFlowView {
	return mbFlowView{
		ID: f.ID(), Name: f.Name(), Stages: mbStagesOf(f.Stages()), PathIDs: f.StagePathIds(), Status: f.Status(), Active: f.IsActive(),
		Created: f.CreatedAt().UnixNano(), Updated: f.UpdatedAt().UnixNano(), Version: f.Version(), Snapshot: f.Snapshot(),
	}
}

func mbUnusedPath(ss []mbStage) (shared.PathId, bool) {
	for _, p := range mbFlowPaths {
		if !slices.ContainsFunc(ss, func(s mbStage) bool { return s.Path == p }) {
			return p, true
		}
	}
	return "", false
}

func mbFreshStages(t *rapid.T) []mbStage {
	paths := rapid.SliceOfNDistinct(rapid.SampledFrom(mbFlowPaths), 1, 4, rapid.ID[shared.PathId]).Draw(t, "paths")
	out := make([]mbStage, len(paths))
	for i, p := range paths {
		out[i] = mbStage{Path: p, Kind: rapid.SampledFrom(mbFlowKinds).Draw(t, "kind")}
	}
	return out
}

// mbFlowNext draws the next valid (name, stages) from the current model.
func (h *mbFlowHarness) mbFlowNext(t *rapid.T) (string, []mbStage) {
	name, stages := h.name, slices.Clone(h.stages)
	switch rapid.IntRange(0, 7).Draw(t, "mode") {
	case 0: // the same content
	case 1:
		name = rapid.SampledFrom(mbFlowNames).Draw(t, "name")
	case 2, 3: // one stage's type redrawn
		stages[rapid.IntRange(0, len(stages)-1).Draw(t, "kindAt")].Kind = rapid.SampledFrom(mbFlowKinds).Draw(t, "newKind")
	case 4:
		if p, ok := mbUnusedPath(stages); ok {
			stages = append(stages, mbStage{Path: p, Kind: rapid.SampledFrom(mbFlowKinds).Draw(t, "addKind")})
		}
	case 5:
		if len(stages) > 1 {
			stages = stages[:len(stages)-1]
		}
	case 6: // same stages, another order
		stages = rapid.Permutation(stages).Draw(t, "order")
	default:
		name, stages = rapid.SampledFrom(mbFlowNames).Draw(t, "freshName"), mbFreshStages(t)
	}
	return name, stages
}

func mbFlowInject(t *rapid.T, name string, stages []mbStage) (string, []mbStage, mbFlowFault) {
	fault := rapid.SampledFrom([]mbFlowFault{mbFlowEmptyName, mbFlowNoStages, mbFlowEmptyStage, mbFlowDuplicate}).Draw(t, "fault")
	switch fault {
	case mbFlowEmptyName:
		name = ""
	case mbFlowNoStages:
		stages = nil
	case mbFlowEmptyStage: // the zero Stage, at any position
		at := rapid.IntRange(0, len(stages)).Draw(t, "emptyAt")
		stages = slices.Insert(stages, at, mbStage{})
	default:
		dup := stages[rapid.IntRange(0, len(stages)-1).Draw(t, "dupOf")]
		stages = append(stages, mbStage{Path: dup.Path, Kind: rapid.SampledFrom(mbFlowKinds).Draw(t, "dupKind")})
	}
	return name, stages, fault
}

func mbFlowBuild(t *rapid.T, stages []mbStage) []processflow.Stage {
	if stages == nil {
		return nil
	}
	out := make([]processflow.Stage, 0, len(stages))
	for _, s := range stages {
		if s == (mbStage{}) {
			out = append(out, processflow.Stage{})
			continue
		}
		st, err := processflow.NewStage(s.Path, s.Kind)
		if err != nil {
			t.Fatalf("NewStage(%+v) = %v", s, err)
		}
		out = append(out, st)
	}
	return out
}

type mbFlowHarness struct {
	cov *modelCoverage
	f   *processflow.ProcessFlow

	id      processflow.FlowId
	name    string
	stages  []mbStage
	retired bool
	version int
	created time.Time
	updated time.Time
	now     time.Time
}

func (h *mbFlowHarness) tick(t *rapid.T) {
	h.now = h.now.Add(time.Duration(rapid.IntRange(0, 3).Draw(t, "ticks")) * (time.Minute + 789*time.Nanosecond))
}

func (h *mbFlowHarness) wantState() processflow.State {
	status := processflow.StatusActive
	if h.retired {
		status = processflow.StatusRetired
	}
	snaps := make([]processflow.StageSnapshot, len(h.stages))
	for i, s := range h.stages {
		snaps[i] = processflow.StageSnapshot{PathId: string(s.Path), ProcessType: string(s.Kind)}
	}
	return processflow.State{FlowId: h.id, Name: h.name, Stages: snaps, Status: status, Version: h.version}
}

func (h *mbFlowHarness) want() mbFlowView {
	st := h.wantState()
	ids := make([]shared.PathId, len(h.stages))
	for i, s := range h.stages {
		ids[i] = s.Path
	}
	return mbFlowView{
		ID: h.id, Name: h.name, Stages: slices.Clone(h.stages), PathIDs: ids, Status: st.Status, Active: !h.retired,
		Created: h.created.UnixNano(), Updated: h.updated.UnixNano(), Version: h.version, Snapshot: st,
	}
}

func (h *mbFlowHarness) predictRevise(name string, stages []mbStage, fault mbFlowFault) (string, error) {
	switch {
	case h.retired:
		return "refused:retired", processflow.ErrFlowRetired
	case fault != mbFlowNoFault:
		return "refused:" + string(fault), mbFlowFaultErr[fault]
	case name == h.name && reflect.DeepEqual(stages, h.stages):
		return "noop:revise", nil
	}
	return "ok:revise", nil
}

func (h *mbFlowHarness) revise(t *rapid.T) {
	h.tick(t)
	name, stages := h.mbFlowNext(t)
	fault := mbFlowNoFault
	if rapid.IntRange(0, 2).Draw(t, "broken") == 0 {
		name, stages, fault = mbFlowInject(t, name, stages)
	}
	label, wantErr := h.predictRevise(name, stages, fault)
	arg := mbFlowBuild(t, stages)
	changed, err := h.f.Revise(name, arg, h.now)
	if len(arg) > 0 {
		arg[0] = processflow.Stage{} // the caller reusing its slice must not reach the flow
	}
	if wantErr != nil {
		if !errors.Is(err, wantErr) || changed {
			t.Fatalf("Revise(%q, %+v) = %v, %v; model: %s", name, stages, changed, err, label)
		}
	} else if err != nil || changed != (label == "ok:revise") {
		t.Fatalf("Revise(%q, %+v) = %v, %v; model: %s", name, stages, changed, err, label)
	}
	if label == "ok:revise" {
		h.name, h.stages, h.version, h.updated = name, stages, h.version+1, h.now
		want := processflow.ProcessFlowRevised{State: h.wantState(), At: h.now}
		if got := h.f.RevisedEvent(h.now); !reflect.DeepEqual(got, want) {
			t.Fatalf("RevisedEvent = %+v\nmodel = %+v", got, want)
		}
	}
	h.cov.hit(label)
	h.check(t)
}

func (h *mbFlowHarness) retire(t *rapid.T) {
	h.tick(t)
	changed := h.f.Retire(h.now)
	if changed == h.retired {
		t.Fatalf("Retire = %v on a flow the model holds as retired = %v", changed, h.retired)
	}
	if h.retired {
		h.cov.hit("noop:retire")
	} else {
		h.retired, h.version, h.updated = true, h.version+1, h.now
		want := processflow.ProcessFlowRetired{State: h.wantState(), At: h.now}
		if got := h.f.RetiredEvent(h.now); !reflect.DeepEqual(got, want) {
			t.Fatalf("RetiredEvent = %+v\nmodel = %+v", got, want)
		}
		h.cov.hit("ok:retire")
	}
	h.check(t)
}

// check is the invariant: the flow equals the model (Snapshot and every event builder included), readers'
// copies cannot reach it, a Rehydrate from the getters is the same flow, and the version is 1 + accepted changes.
func (h *mbFlowHarness) check(t *rapid.T) {
	want := h.want()
	if got := mbFlowViewOf(h.f); !reflect.DeepEqual(got, want) {
		t.Fatalf("flow = %+v\nmodel = %+v", got, want)
	}
	if got := h.f.DefinedEvent(h.now); !reflect.DeepEqual(got, processflow.ProcessFlowDefined{State: want.Snapshot, At: h.now}) {
		t.Fatalf("DefinedEvent = %+v, model state %+v", got, want.Snapshot)
	}
	h.f.Stages()[0] = processflow.Stage{}
	h.f.StagePathIds()[0] = "scribbled"
	h.f.Snapshot().Stages[0].PathId = "scribbled"
	if got := mbFlowViewOf(h.f); !reflect.DeepEqual(got, want) {
		t.Fatalf("a reader's copy changed the flow: %+v", got)
	}
	back := processflow.Rehydrate(h.f.ID(), h.f.Name(), h.f.Stages(), h.f.Status(), h.f.CreatedAt(), h.f.UpdatedAt(), h.f.Version())
	if got := mbFlowViewOf(back); !reflect.DeepEqual(got, want) {
		t.Fatalf("Rehydrate(getters) = %+v\nmodel = %+v", got, want)
	}
	if want.Name == "" || len(want.Stages) == 0 || want.Version < 1 {
		t.Fatalf("model left the legal set: %+v", want)
	}
}

func (h *mbFlowHarness) state() string { return string(h.wantState().Status) }

func runProcessFlowModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		now := time.Date(2026, 10, 1, 8, 0, 0, 123456789, time.FixedZone("BRT", -3*60*60))
		h := &mbFlowHarness{
			cov: cov, id: rapid.SampledFrom([]processflow.FlowId{"flow-1", "f", "outbound-v2"}).Draw(t, "id"),
			name: rapid.SampledFrom(mbFlowNames).Draw(t, "startName"), stages: mbFreshStages(t), version: 1,
			created: now, updated: now, now: now,
		}
		arg := mbFlowBuild(t, h.stages)
		f, err := processflow.Define(h.id, h.name, arg, now)
		if err != nil {
			t.Fatalf("Define(%q, %+v) = %v", h.name, h.stages, err)
		}
		arg[0] = processflow.Stage{}
		h.f = f
		h.check(t)
		// three revise keys against one retire: Retire is absorbing, so a uniform menu would leave the active
		// revise outcomes rare.
		cov.repeat(t, map[string]func(*rapid.T){
			"revise": h.revise, "reviseMore": h.revise, "reviseAgain": h.revise, "retire": h.retire,
		}, h.check, h.state)
	})
}

// TestProcessFlowModelProp runs random Revise / Retire sequences (same content, renamed, a stage retyped, added,
// dropped or reordered, a fresh flow, one rule broken, after retirement) against the model: return values, errors,
// the version, every event builder's payload, reader copies and Rehydrate(getters).
func TestProcessFlowModelProp(t *testing.T) {
	runProcessFlowModel(t, nil)
}

// TestProcessFlowModelPropCoverage: at rapid's default 100 checks the generator reaches both states and every outcome
// of both commands (each refusal kind, no-op and change; first and repeated retirement).
func TestProcessFlowModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runProcessFlowModel(t, cov)
	cov.require(t, []string{string(processflow.StatusActive), string(processflow.StatusRetired)},
		"ok:revise", "noop:revise", "refused:retired", "refused:name", "refused:no-stages", "refused:empty-stage",
		"refused:duplicate", "ok:retire", "noop:retire")
}
