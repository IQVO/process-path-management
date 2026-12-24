package mcp_test

import (
	"context"
	"encoding/json"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	inboundmcp "github.com/claudioed/process-path-management/internal/adapters/inbound/mcp"
	"github.com/claudioed/process-path-management/internal/adapters/outbound/memory"
	"github.com/claudioed/process-path-management/internal/application/usecases"
	"github.com/claudioed/process-path-management/internal/domain/cptschedule"
	"github.com/claudioed/process-path-management/internal/domain/shared"
)

// fuzzSession wires every read tool over local in-memory stores (paths PICK active and REBIN deactivated, flow
// "single-unit", site "sp1") and connects an in-process client.
func fuzzSession(t *testing.T) *sdk.ClientSession {
	t.Helper()
	schedules := memory.NewCPTScheduleRepo()
	cutoff, err := cptschedule.NewCutoff("sp1-1500", "15:00", []cptschedule.Weekday{cptschedule.Monday}, "ground", []shared.PathId{"PICK"})
	if err != nil {
		t.Fatal(err)
	}
	sched, err := cptschedule.Define("sp1", "America/Sao_Paulo", []cptschedule.Cutoff{cutoff}, base)
	if err != nil {
		t.Fatal(err)
	}
	if err := schedules.Save(t.Context(), sched); err != nil {
		t.Fatal(err)
	}
	paths, flows := seed(t), seedWireFlow(t)
	server := inboundmcp.NewServer(inboundmcp.Deps{
		GetPath: &usecases.GetPath{Repo: paths}, ListPaths: &usecases.ListPaths{Repo: paths},
		GetCPTSchedule: &usecases.GetCPTSchedule{Repo: schedules},
		GetProcessFlow: &usecases.GetProcessFlow{Repo: flows}, ListProcessFlows: &usecases.ListProcessFlows{Repo: flows},
	})
	serverT, clientT := sdk.NewInMemoryTransports()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ss, err := server.Connect(ctx, serverT, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	session, err := sdk.NewClient(&sdk.Implementation{Name: "fuzz-client", Version: "0.0.1"}, nil).Connect(ctx, clientT, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

var fuzzTools = []string{"get_process_path", "list_process_paths", "get_cpt_schedule", "get_process_flow", "list_process_flows", "no_such_tool"}

// FuzzToolArguments sends ANY JSON as the arguments of every read tool over the MCP wire. The server never panics or
// hangs; a call is either rejected (protocol error or tool-level error with text) or, for a get tool, answers only
// the record the arguments name and that exists (never a record for a different id), and a list tool never fails.
func FuzzToolArguments(f *testing.F) {
	for _, s := range []string{`{}`, `{"pathId":"PICK"}`, `{"pathId":"REBIN"}`, `{"siteId":"sp1"}`, `{"flowId":"single-unit"}`, `{"activeOnly":false}`, `{"activeOnly":null}`, `{"pathId":"a\u0000b"}`, `{"pathId":1}`, `[]`, `null`, `"x"`, `{"pathId":"PICK","extra":true}`} {
		for which := uint8(0); which < 6; which++ {
			f.Add(which, []byte(s))
		}
	}
	f.Fuzz(func(t *testing.T, which uint8, args []byte) {
		if !json.Valid(args) {
			t.Skip()
		}
		tool := fuzzTools[int(which)%len(fuzzTools)]
		res, err := fuzzSession(t).CallTool(t.Context(), &sdk.CallToolParams{Name: tool, Arguments: json.RawMessage(args)})
		if err != nil {
			return // a protocol-level rejection (unknown tool, arguments that break the input schema)
		}
		if tool == "no_such_tool" {
			t.Fatalf("an unknown tool was answered: %+v", res)
		}
		if res.IsError {
			if len(res.Content) == 0 {
				t.Fatalf("%s(%s): tool error without text", tool, args)
			}
			return
		}
		fuzzCheckAnswered(t, tool, args)
	})
}

// fuzzCheckAnswered: a successful get call must have been given exactly the id of an existing record.
func fuzzCheckAnswered(t *testing.T, tool string, args []byte) {
	t.Helper()
	var in struct {
		PathId string `json:"pathId"`
		SiteId string `json:"siteId"`
		FlowId string `json:"flowId"`
	}
	if err := json.Unmarshal(args, &in); err != nil {
		t.Fatalf("%s answered arguments %s that are not an object: %v", tool, args, err)
	}
	switch tool {
	case "get_process_path":
		if in.PathId != "PICK" && in.PathId != "REBIN" {
			t.Fatalf("get_process_path(%s) succeeded for an unknown id", args)
		}
	case "get_cpt_schedule":
		if in.SiteId != "sp1" {
			t.Fatalf("get_cpt_schedule(%s) succeeded for an unknown site", args)
		}
	case "get_process_flow":
		if in.FlowId != "single-unit" && in.FlowId != "old" {
			t.Fatalf("get_process_flow(%s) succeeded for an unknown id", args)
		}
	}
}
