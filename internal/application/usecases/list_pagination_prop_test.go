package usecases_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/application/usecases"
	"github.com/claudioed/process-path-management/internal/domain/processflow"
	"github.com/claudioed/process-path-management/internal/domain/processpath"
	"github.com/claudioed/process-path-management/internal/domain/shared"
)

// propCatalogueSize draws sizes around the internal page size (500): just below, on and just above one and two pages.
func propCatalogueSize(t *rapid.T) int {
	return rapid.OneOf(rapid.IntRange(0, 5), rapid.SampledFrom([]int{499, 500, 501, 999, 1000, 1001, 1002})).Draw(t, "size")
}

func propPadded(n int) string {
	return string(rune('a'+n/676%26)) + string(rune('a'+n/26%26)) + string(rune('a'+n%26))
}

// propWantIDs picks the expected id list of a view.
func propWantIDs[T any](activeOnly bool, all, active []T) []T {
	if activeOnly {
		return active
	}
	return all
}

// TestListPathsWalksEveryPageOnceProp: Execute returns every stored path exactly once, in id order, for catalogues that
// span none, one, two or three internal pages and for both the active-only and the full view.
func TestListPathsWalksEveryPageOnceProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		repo := newFakeRepo()
		all, active := propSeedPaths(t, repo, propCatalogueSize(t))
		uc := &usecases.ListPaths{Repo: repo}
		for _, activeOnly := range []bool{true, false} {
			got, err := uc.Execute(context.Background(), activeOnly)
			if err != nil {
				t.Fatal(err)
			}
			ids := make([]shared.PathId, len(got))
			for i, p := range got {
				ids[i] = p.ID()
			}
			if want := propWantIDs(activeOnly, all, active); !slices.Equal(ids, want) {
				t.Fatalf("activeOnly=%v over %d paths: got %d ids, want %d (sorted, no duplicates, none missing)", activeOnly, len(all), len(ids), len(want))
			}
		}
	})
}

func propSeedPaths(t *rapid.T, repo *fakeRepo, n int) (all, active []shared.PathId) {
	now := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		id := shared.PathId("p-" + propPadded(i))
		p, err := processpath.Define(id, "pick", true, []shared.Capability{"pick"}, shared.DestinationLocationRoleUnset, time.Hour, shared.Eligibility{}, shared.Intake{}, now)
		if err != nil {
			t.Fatal(err)
		}
		if i%7 == 3 {
			p.Deactivate(now)
		} else {
			active = append(active, id)
		}
		if err := repo.Save(context.Background(), p); err != nil {
			t.Fatal(err)
		}
		all = append(all, id)
	}
	return all, active
}

// TestListProcessFlowsWalksEveryPageOnceProp is the same property for flows.
func TestListProcessFlowsWalksEveryPageOnceProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		repo := newFakeFlowRepo()
		all, active := propSeedFlows(t, repo, propCatalogueSize(t))
		uc := &usecases.ListProcessFlows{Repo: repo}
		for _, activeOnly := range []bool{true, false} {
			got, err := uc.Execute(context.Background(), activeOnly)
			if err != nil {
				t.Fatal(err)
			}
			ids := make([]processflow.FlowId, len(got))
			for i, f := range got {
				ids[i] = f.ID()
			}
			if want := propWantIDs(activeOnly, all, active); !slices.Equal(ids, want) {
				t.Fatalf("activeOnly=%v over %d flows: got %d ids, want %d", activeOnly, len(all), len(ids), len(want))
			}
		}
	})
}

func propSeedFlows(t *rapid.T, repo *fakeFlowRepo, n int) (all, active []processflow.FlowId) {
	now := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	stage, err := processflow.NewStage("PICK", processflow.ProcessTypePick)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		id := processflow.FlowId("f-" + propPadded(i))
		f, err := processflow.Define(id, "flow", []processflow.Stage{stage}, now)
		if err != nil {
			t.Fatal(err)
		}
		if i%5 == 2 {
			f.Retire(now)
		} else {
			active = append(active, id)
		}
		if err := repo.Create(context.Background(), f); err != nil {
			t.Fatal(err)
		}
		all = append(all, id)
	}
	return all, active
}
