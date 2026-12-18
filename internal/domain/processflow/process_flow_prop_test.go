package processflow_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/domain/processflow"
	"github.com/claudioed/process-path-management/internal/domain/shared"
)

type propStage struct {
	path shared.PathId
	kind processflow.ProcessType
}

func propDrawStages(t *rapid.T, label string) []propStage {
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) propStage {
		return propStage{
			path: rapid.SampledFrom([]shared.PathId{"PICK", "PACK", "REBIN", "SLAM", ""}).Draw(t, "path"),
			kind: rapid.SampledFrom([]processflow.ProcessType{"PICK", "REBIN", "PACK", "SLAM", "DISPATCH", "ARRIVAL", "RELOCATE", "REPLENISH", "TELEPORT", ""}).Draw(t, "kind"),
		}
	}), 0, 5).Draw(t, label)
}

func propBuild(t *rapid.T, in []propStage) ([]processflow.Stage, error) {
	out := make([]processflow.Stage, 0, len(in))
	for _, s := range in {
		st, err := processflow.NewStage(s.path, s.kind)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, nil
}

// propFlowModel is the oracle of one ProcessFlow. Version moves by one per effective change (Revise with different
// content, the first Retire); a retired flow is frozen and Retire is idempotent.
type propFlowModel struct {
	f       *processflow.ProcessFlow
	now     time.Time
	name    string
	stages  []processflow.Stage
	retired bool
	version int
	updated time.Time
}

func propWantFlowError(name string, stages []propStage) error {
	if name == "" {
		return processflow.ErrEmptyName
	}
	if len(stages) == 0 {
		return processflow.ErrNoStages
	}
	seen := map[shared.PathId]bool{}
	for _, s := range stages {
		switch {
		case s.path == "":
			return processflow.ErrEmptyStagePathId
		case !s.kind.Valid():
			return processflow.ErrInvalidProcessType
		case seen[s.path]:
			return processflow.ErrDuplicateStagePath
		}
		seen[s.path] = true
	}
	return nil
}

// propWantStageError is the oracle of NewStage over the first stage that cannot be built.
func propWantStageError(raw []propStage) error {
	for _, s := range raw {
		switch {
		case s.path == "":
			return processflow.ErrEmptyStagePathId
		case !s.kind.Valid():
			return processflow.ErrInvalidProcessType
		}
	}
	return nil
}

func (m *propFlowModel) revise(t *rapid.T) {
	m.now = m.now.Add(time.Duration(rapid.IntRange(0, 60).Draw(t, "minutes")) * time.Minute)
	name := rapid.SampledFrom([]string{"", "outbound", "returns"}).Draw(t, "name")
	raw := propDrawStages(t, "stages")
	stages, buildErr := propBuild(t, raw)
	if buildErr != nil { // an invalid stage never reaches a flow: NewStage refuses the first bad one
		if want := propWantStageError(raw); !errors.Is(buildErr, want) {
			t.Fatalf("NewStage refused with %v, oracle says %v", buildErr, want)
		}
		return
	}
	changed, err := m.f.Revise(name, stages, m.now)
	m.settle(t, name, stages, propWantFlowError(name, raw), changed, err)
}

// settle checks the outcome of Revise against the oracle and moves the oracle on an accepted change.
func (m *propFlowModel) settle(t *rapid.T, name string, stages []processflow.Stage, want error, changed bool, err error) {
	switch {
	case m.retired:
		if !errors.Is(err, processflow.ErrFlowRetired) || changed {
			t.Fatalf("Revise on a retired flow = %v, %v", changed, err)
		}
	case want != nil:
		if !errors.Is(err, want) || changed {
			t.Fatalf("Revise = %v, %v, want %v", changed, err, want)
		}
	case name == m.name && slices.Equal(stages, m.stages):
		if err != nil || changed {
			t.Fatalf("Revise with the current content = %v, %v, want a no-op", changed, err)
		}
	default:
		if err != nil || !changed {
			t.Fatalf("Revise = %v, %v, want a change", changed, err)
		}
		m.name, m.stages, m.version, m.updated = name, stages, m.version+1, m.now
	}
}

func (m *propFlowModel) retire(t *rapid.T) {
	m.now = m.now.Add(time.Duration(rapid.IntRange(0, 60).Draw(t, "minutes")) * time.Minute)
	changed := m.f.Retire(m.now)
	if changed == m.retired {
		t.Fatalf("Retire changed = %v on a flow with retired = %v", changed, m.retired)
	}
	if !m.retired {
		m.retired, m.version, m.updated = true, m.version+1, m.now
	}
}

func (m *propFlowModel) check(t *rapid.T) {
	f := m.f
	if f.Name() != m.name || !slices.Equal(f.Stages(), m.stages) || f.IsActive() == m.retired || f.Version() != m.version || !f.UpdatedAt().Equal(m.updated) {
		t.Fatalf("flow = %q %v active %v v%d updated %v; oracle = %q %v retired %v v%d updated %v",
			f.Name(), f.Stages(), f.IsActive(), f.Version(), f.UpdatedAt(), m.name, m.stages, m.retired, m.version, m.updated)
	}
	ids := f.StagePathIds()
	if len(ids) != len(m.stages) || len(slices.Compact(slices.Sorted(slices.Values(ids)))) != len(ids) {
		t.Fatalf("StagePathIds = %v, want one distinct id per stage", ids)
	}
	if len(ids) > 0 {
		f.Stages()[0] = processflow.Stage{}
		if f.Stages()[0].PathId() == "" {
			t.Fatal("Stages leaks its backing slice")
		}
	}
}

// TestProcessFlowFollowsItsModel runs random Revise / Retire sequences against the oracle above.
func TestProcessFlowFollowsItsModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		now := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
		pick, _ := processflow.NewStage("PICK", processflow.ProcessTypePick)
		f, err := processflow.Define("flow-1", "outbound", []processflow.Stage{pick}, now)
		if err != nil {
			t.Fatal(err)
		}
		m := &propFlowModel{f: f, now: now, name: "outbound", stages: []processflow.Stage{pick}, version: 1, updated: now}
		m.check(t)
		t.Repeat(map[string]func(*rapid.T){"revise": m.revise, "retire": m.retire, "": m.check})
	})
}

// TestValidateDefinitionAgreesWithDefine: the standalone validator and Define accept and refuse exactly the same
// definitions with the same error.
func TestValidateDefinitionAgreesWithDefine(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		name := rapid.SampledFrom([]string{"", "outbound"}).Draw(t, "name")
		raw := propDrawStages(t, "stages")
		stages, err := propBuild(t, raw)
		if err != nil {
			return
		}
		verr := processflow.ValidateDefinition(name, stages)
		_, derr := processflow.Define("f", name, stages, time.Now())
		if !errors.Is(verr, derr) && !errors.Is(derr, verr) {
			t.Fatalf("ValidateDefinition = %v, Define = %v", verr, derr)
		}
		if want := propWantFlowError(name, raw); !errors.Is(verr, want) && !errors.Is(want, verr) {
			t.Fatalf("ValidateDefinition = %v, oracle = %v", verr, want)
		}
	})
}
