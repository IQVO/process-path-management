package a2a

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/claudioed/process-path-management/internal/application/usecases"
	"github.com/claudioed/process-path-management/internal/domain/shared"
)

// tracerName is the OTel instrumentation scope for A2A skill spans, mirroring
// the MCP adapter's mcp.tool spans.
const tracerName = "github.com/claudioed/process-path-management/internal/adapters/inbound/a2a"

// Skill ids advertised on the Agent Card (see Card). Two goal-shaped catalogue
// skills (ADR 0046), each fronting the get + list MCP tools of one aggregate
// (ADR 0006, ADR 0042); the MCP tools keep their own names and stay untouched.
const (
	skillProcessPathCatalogue = "process_path_catalogue"
	skillProcessFlowCatalogue = "process_flow_catalogue"
)

// skillRequest is the wire contract of every skill call: the first meaningful
// message part carries (as a Data part, or a Text part holding the same JSON)
// the skill id and its arguments. Strict on purpose: an agent client is
// machine-to-machine, so unknown fields are rejected, never ignored, and a
// misspelled name like "activeOnlyy" must not silently fall back to the
// active-only default. (Go's encoding/json matches field names
// case-insensitively, so "activeonly" still reaches activeOnly; only
// genuinely unknown names are refused.)
type skillRequest struct {
	Skill     string          `json:"skill"`
	Arguments json.RawMessage `json:"arguments"`
}

// processPathCatalogueArgs is the argument shape of the path catalogue skill:
// PathId present reads that one path; absent reads the list.
type processPathCatalogueArgs struct {
	PathId *string `json:"pathId"`
	// ActiveOnly applies to the list only and defaults to true when omitted,
	// matching the REST and MCP default view.
	ActiveOnly *bool `json:"activeOnly"`
}

// answer maps one incoming message to a skill and returns the agent's reply
// Message. It is the whole executor body: this is a message-only agent, so a
// skill run is exactly one request mapped to one answer (ADR 0039).
func answer(ctx context.Context, deps Deps, ec *a2asrv.ExecutorContext) a2a.Event {
	req, problem := parseSkillRequest(ec)
	if problem != nil {
		return reply(ec, envelope{Skill: "", Problem: problem}, problem.summary())
	}

	skill := spanSkill(req.Skill)
	ctx, span := otel.Tracer(tracerName).Start(ctx, "a2a.skill "+skill)
	defer span.End()
	span.SetAttributes(attribute.String("a2a.skill", skill))

	dto, problem := run(ctx, deps, req)
	if problem != nil {
		span.SetStatus(codes.Error, problem.Title) // Detail quotes client text
		return reply(ec, envelope{Skill: req.Skill, Problem: problem}, problem.summary())
	}
	return reply(ec, envelope{Skill: req.Skill, Data: dto}, dto.Summary())
}

// run dispatches one validated request to its skill.
func run(ctx context.Context, deps Deps, req skillRequest) (skillDTO, *problem) {
	switch req.Skill {
	case skillProcessPathCatalogue:
		return deps.processPathCatalogue(ctx, req.Arguments)
	default:
		if dto, problem, handled := runFlowSkill(ctx, deps, req); handled {
			return dto, problem
		}
		return skillDTO{}, problemUnknownSkill(req.Skill)
	}
}

// reply builds the agent Message for one skill run: a Data part carrying the
// structured envelope and a Text part carrying the one-line summary, bound to
// the caller's context (and task, when the client referenced one).
func reply(ec *a2asrv.ExecutorContext, env envelope, summary string) a2a.Event {
	return a2a.NewMessageForTask(a2a.MessageRoleAgent, ec, a2a.NewDataPart(env), a2a.NewTextPart(summary))
}

// parseSkillRequest extracts the skillRequest from the message's first
// meaningful part. A Data part (or a Text part holding the same JSON object)
// is accepted; anything else is a request-shape problem, answered, not
// raised, because a malformed delegation is a business answer for the calling
// agent, not a transport failure.
func parseSkillRequest(ec *a2asrv.ExecutorContext) (skillRequest, *problem) {
	msg := ec.Message
	if msg == nil || len(msg.Parts) == 0 {
		return skillRequest{}, problemMalformedRequest("the message carries no parts")
	}
	raw, err := partJSON(msg.Parts[0])
	if err != nil {
		return skillRequest{}, problemMalformedRequest(fmt.Sprintf("the first message part is not a skill request: %v", err))
	}
	var req skillRequest
	if err := decodeStrict(raw, &req); err != nil {
		return skillRequest{}, problemMalformedRequest(fmt.Sprintf("the skill request is not valid: %v", err))
	}
	if req.Skill == "" {
		return skillRequest{}, problemMalformedRequest(`the skill request carries no "skill" field`)
	}
	return req, nil
}

// partJSON renders one part's content as the JSON bytes of a skill request.
func partJSON(part *a2a.Part) ([]byte, error) {
	switch content := part.Content.(type) {
	case a2a.Data:
		return json.Marshal(content.Value)
	case a2a.Text:
		return []byte(string(content)), nil
	default:
		return nil, errors.New("expected a data part (or a text part holding the skill JSON)")
	}
}

// decodeStrict decodes one JSON document into dst, rejecting unknown fields
// and trailing data. Absent arguments decode as the empty object so each
// skill's own required-field checks produce the specific problem.
func decodeStrict(raw []byte, dst any) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = []byte("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the JSON document")
	}
	return nil
}

// processPathCatalogue is the path catalogue skill: with pathId it is the
// single-path read (GetPath), without it the list read (ListPaths), the same
// use cases the REST and MCP adapters use. activeOnly belongs to the list and
// is refused beside a pathId rather than silently ignored.
func (d Deps) processPathCatalogue(ctx context.Context, rawArgs json.RawMessage) (skillDTO, *problem) {
	var args processPathCatalogueArgs
	if err := decodeStrict(rawArgs, &args); err != nil {
		return skillDTO{}, problemInvalidArgument(fmt.Errorf("arguments: %w", err))
	}
	if args.PathId == nil {
		return d.listProcessPaths(ctx, args.ActiveOnly)
	}
	if prob := checkIdForm("pathId", *args.PathId, args.ActiveOnly); prob != nil {
		return skillDTO{}, prob
	}
	p, err := d.GetPath.Execute(ctx, shared.PathId(*args.PathId))
	if err != nil {
		return skillDTO{}, problemFromUseCase(ctx, err, *args.PathId)
	}
	data := toProcessPathDTO(p)
	return skillDTO{ProcessPath: &data, summary: summarizePath(data)}, nil
}

// checkIdForm validates the single-record form of a catalogue skill: the id
// must not be blank and activeOnly (a list argument) is refused beside it.
func checkIdForm(name, id string, activeOnly *bool) *problem {
	if activeOnly != nil {
		return problemInvalidArgument(fmt.Errorf("activeOnly applies to the list; omit it when %s is given", name))
	}
	if strings.TrimSpace(id) == "" {
		return problemInvalidArgument(fmt.Errorf("%s must not be blank", name))
	}
	return nil
}

// listProcessPaths is the catalogue list read; activeOnly defaults to true.
func (d Deps) listProcessPaths(ctx context.Context, activeOnlyArg *bool) (skillDTO, *problem) {
	activeOnly := true
	if activeOnlyArg != nil {
		activeOnly = *activeOnlyArg
	}
	paths, err := d.ListPaths.Execute(ctx, activeOnly)
	if err != nil {
		return skillDTO{}, problemFromUseCase(ctx, err, "")
	}
	dtos := make([]processPathDTO, 0, len(paths))
	for _, p := range paths {
		dtos = append(dtos, toProcessPathDTO(p))
	}
	data := processPathsDTO{ActiveOnly: activeOnly, Paths: dtos}
	return skillDTO{ProcessPaths: &data, summary: summarizePaths(data)}, nil
}

// problemFromUseCase maps a use case error to a problem answer, using the
// SAME classification as the REST adapter (internal/adapters/inbound/http
// statusFor and problemCatalog) for the errors a read can raise: a missing
// path is 404 path-not-found and anything unrecognised is 500 internal-error.
// (The REST adapter's 409 and 422 classes belong to writes this read-only
// agent does not offer.) The detail is adapter-owned text, so the shared
// error's "usecases:" prefix never reaches an agent client. Domain rejections
// are EXPECTED business outcomes and are answered as RFC 7807-shaped
// problems; anything unrecognised is still answered as a problem, so the
// calling agent always receives a structured, machine-readable result.
func problemFromUseCase(ctx context.Context, err error, pathId string) *problem {
	switch {
	case errors.Is(err, usecases.ErrPathNotFound):
		return &problem{Type: problemTypeBase + "/path-not-found", Title: "No process path exists with this id", Detail: fmt.Sprintf("no process path exists with pathId %q", pathId), Status: 404}
	default:
		slog.ErrorContext(ctx, "a2a skill failed", "error", errText(err))
		return &problem{Type: problemTypeBase + "/internal-error", Title: "An unexpected internal error occurred", Detail: "the skill failed; see server logs (trace id in the response metadata)", Status: 500}
	}
}
