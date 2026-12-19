package processflow_test

import (
	"errors"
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

// TestValidateDefinitionAgreesWithDefineProp: the standalone validator and Define accept and refuse exactly the same
// definitions with the same error.
func TestValidateDefinitionAgreesWithDefineProp(t *testing.T) {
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
