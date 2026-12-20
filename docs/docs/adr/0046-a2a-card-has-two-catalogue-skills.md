---
id: 0046-a2a-card-has-two-catalogue-skills
slug: /adr/0046-a2a-card-has-two-catalogue-skills
title: "0046. The A2A card offers two catalogue skills, not four per-endpoint ones"
sidebar_label: "0046. Two A2A catalogue skills"
description: "ADR 0046: the Agent Card consolidates the four read skills (get/list process path, get/list process flow) into two goal-shaped read-only L1 skills, process_path_catalogue and process_flow_catalogue; an optional id selects one record, no id lists. Same use cases, same answers, same strict argument decoding; the MCP surface is untouched."
---

# 0046. The A2A card offers two catalogue skills, not four per-endpoint ones

## Status

Accepted (2026-12-20). Refines the skill surface of
[ADR 0039](./0039-a2a-inbound-adapter.md) (curated read-only skills, two at
introduction) and of [ADR 0042](./0042-process-flows.md) (which added two flow
skills). Authority is unchanged ([ADR 0041](./0041-agent-authority-levels-and-complete-mcp-surface.md)).
No new capability: the catalogue still changes only through REST. The MCP
surface is not touched.

## Context

The fleet A2A rule is curated, goal-shaped skills: at most two per context,
never one per endpoint; a write skill exists only when MCP already offers that
exact write; a read-only MCP charter means a read-only agent. ADR 0039 started
with two skills (`get_process_path`, `list_process_paths`); ADR 0042 added
`get_process_flow` and `list_process_flows`, leaving four skills that mirror the
four read MCP tools one for one. Assets Control reports this as
`A2A_TOO_MANY_SKILLS`.

## Decision

1. The card declares exactly two skills, both read-only, both tagged
   `authority:L1` (one level each):
   - `process_path_catalogue`, arguments `{[pathId], [activeOnly]}`:
     `pathId` present answers that one path (deactivated paths too); absent
     lists the catalogue, active paths by default, every path with
     `activeOnly=false`.
   - `process_flow_catalogue`, arguments `{[flowId], [activeOnly]}`: the same
     shape for process flows (retired flows with `activeOnly=false`).
2. Behaviour is delegated to the same use cases as before (`GetPath`,
   `ListPaths`, `GetProcessFlow`, `ListProcessFlows`); the reply data shapes
   (`processPath`, `processPaths`, `processFlow`, `processFlows`), the one-line
   summaries and the problem answers (`404 path-not-found` / `flow-not-found`
   for an unknown id) are unchanged. The envelope's `skill` field now carries
   the new id.
3. Argument decoding stays strict: unknown arguments are refused. `activeOnly`
   belongs to the list, so it is also refused (400 `invalid-argument`) beside an
   id, never silently ignored. A present but blank id is a 400, never a list.
   The flow skill is served only when both flow use cases are wired, as the
   composition root always does.
4. The ids `get_process_path`, `list_process_paths`, `get_process_flow` and
   `list_process_flows` leave the card and are answered as `unknown-skill`.
   They remain the MCP tool names, and MCP keeps every tool.

## Consequences

- Callers that sent the four old skill ids must move to the two new ids; the
  card version and the fleet card index change with the card. The old ids were
  only ever advertised by this card, so the break is confined to its callers.
- One skill spans a get and a list; the description and the examples state both
  forms so an agent picks by goal ("read the catalogue") rather than by
  endpoint.
- Fuzz and wire tests cover the optional-id selection and its argument refusals.

## Out of scope

- Any write skill, any change to the MCP tools, REST, events or the data model.
- Backward-compatible aliases for the four old ids (rejected: aliases would
  keep four skills on the card).
