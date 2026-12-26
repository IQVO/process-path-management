package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/claudioed/process-path-management/internal/application/usecases"
	"github.com/claudioed/process-path-management/internal/domain/processflow"
)

// processFlowCatalogueArgs is the argument shape of the flow catalogue skill
// (ADR 0042, ADR 0046): FlowId present reads that one flow; absent reads the list.
type processFlowCatalogueArgs struct {
	FlowId *string `json:"flowId"`
	// ActiveOnly applies to the list only and defaults to true when omitted,
	// like the REST and MCP views.
	ActiveOnly *bool `json:"activeOnly"`
}

// stageDTO is the message-boundary representation of one processflow.Stage.
type stageDTO struct {
	PathId      string `json:"pathId"`
	ProcessType string `json:"processType"`
}

// processFlowDTO is the message-boundary representation of a ProcessFlow
// aggregate: the same fields the MCP tool and the REST wire carry, the stages
// in order.
type processFlowDTO struct {
	FlowId    string     `json:"flowId"`
	Name      string     `json:"name"`
	Stages    []stageDTO `json:"stages"`
	Status    string     `json:"status"`
	Version   int        `json:"version"`
	CreatedAt string     `json:"createdAt"`
	UpdatedAt string     `json:"updatedAt"`
}

// processFlowsDTO is the flow list result of the flow catalogue skill.
type processFlowsDTO struct {
	ActiveOnly bool             `json:"activeOnly"`
	Flows      []processFlowDTO `json:"flows"`
}

func toProcessFlowDTO(f *processflow.ProcessFlow) processFlowDTO {
	stages := f.Stages()
	out := make([]stageDTO, 0, len(stages))
	for _, s := range stages {
		out = append(out, stageDTO{PathId: string(s.PathId()), ProcessType: string(s.ProcessType())})
	}
	return processFlowDTO{
		FlowId:    string(f.ID()),
		Name:      f.Name(),
		Stages:    out,
		Status:    string(f.Status()),
		Version:   f.Version(),
		CreatedAt: f.CreatedAt().Format(timeLayout),
		UpdatedAt: f.UpdatedAt().Format(timeLayout),
	}
}

// summarizeFlow is the one-line text form of one flow: its stages in order.
func summarizeFlow(f processFlowDTO) string {
	stages := make([]string, 0, len(f.Stages))
	for _, s := range f.Stages {
		stages = append(stages, s.PathId+"("+s.ProcessType+")")
	}
	return fmt.Sprintf("%s: %s, version %d, stages %s", f.FlowId, strings.ToLower(f.Status), f.Version, strings.Join(stages, " > "))
}

// summarizeFlows is the one-line text form of the flow list.
func summarizeFlows(list processFlowsDTO) string {
	ids := make([]string, 0, len(list.Flows))
	for _, f := range list.Flows {
		ids = append(ids, f.FlowId)
	}
	scope := "including retired"
	if list.ActiveOnly {
		scope = "active only"
	}
	return fmt.Sprintf("%d process flows (%s): %s", len(list.Flows), scope, strings.Join(ids, ", "))
}

// runFlowSkill dispatches the flow catalogue skill; handled is false for any
// other skill id, or when the flow use cases it needs are not wired.
func runFlowSkill(ctx context.Context, deps Deps, req skillRequest) (dto skillDTO, prob *problem, handled bool) {
	if req.Skill != skillProcessFlowCatalogue || deps.GetProcessFlow == nil || deps.ListProcessFlows == nil {
		return skillDTO{}, nil, false
	}
	dto, prob = deps.processFlowCatalogue(ctx, req.Arguments)
	return dto, prob, true
}

// processFlowCatalogue is the flow catalogue skill: with flowId it is the
// single-flow read (GetProcessFlow), without it the list read
// (ListProcessFlows), the same use cases the REST and MCP adapters use.
// activeOnly belongs to the list and is refused beside a flowId.
func (d Deps) processFlowCatalogue(ctx context.Context, rawArgs json.RawMessage) (skillDTO, *problem) {
	var args processFlowCatalogueArgs
	if err := decodeStrict(rawArgs, &args); err != nil {
		return skillDTO{}, problemInvalidArgument(fmt.Errorf("arguments: %w", err))
	}
	if args.FlowId == nil {
		return d.listProcessFlows(ctx, args.ActiveOnly)
	}
	if prob := checkIdForm("flowId", *args.FlowId, args.ActiveOnly); prob != nil {
		return skillDTO{}, prob
	}
	f, err := d.GetProcessFlow.Execute(ctx, processflow.FlowId(*args.FlowId))
	if err != nil {
		return skillDTO{}, problemFromFlowUseCase(ctx, err, *args.FlowId)
	}
	data := toProcessFlowDTO(f)
	return skillDTO{ProcessFlow: &data, summary: summarizeFlow(data)}, nil
}

// listProcessFlows is the flow list read; activeOnly defaults to true.
func (d Deps) listProcessFlows(ctx context.Context, activeOnlyArg *bool) (skillDTO, *problem) {
	activeOnly := true
	if activeOnlyArg != nil {
		activeOnly = *activeOnlyArg
	}
	flows, err := d.ListProcessFlows.Execute(ctx, activeOnly)
	if err != nil {
		return skillDTO{}, problemFromFlowUseCase(ctx, err, "")
	}
	dtos := make([]processFlowDTO, 0, len(flows))
	for _, f := range flows {
		dtos = append(dtos, toProcessFlowDTO(f))
	}
	data := processFlowsDTO{ActiveOnly: activeOnly, Flows: dtos}
	return skillDTO{ProcessFlows: &data, summary: summarizeFlows(data)}, nil
}

// problemFromFlowUseCase maps a flow read error the way the REST adapter does:
// a missing flow is 404 flow-not-found, anything else 500 (via the shared
// problemFromUseCase).
func problemFromFlowUseCase(ctx context.Context, err error, flowId string) *problem {
	if errors.Is(err, usecases.ErrFlowNotFound) {
		return &problem{Type: problemTypeBase + "/flow-not-found", Title: "No process flow exists with this id", Detail: fmt.Sprintf("no process flow exists with flowId %q", flowId), Status: 404}
	}
	return problemFromUseCase(ctx, err, "")
}
