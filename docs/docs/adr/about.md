---
slug: /adr
title: Architecture Decision Records
sidebar_label: About ADRs
description: Why this service keeps ADRs, the template it uses, and how to propose a new one.
---

# Architecture Decision Records

## What these are

An **Architecture Decision Record (ADR)** captures a single architecturally
significant decision, its context, and its consequences — at the moment it was
made, in the words that were true then.

The value is not the decision; it is the **context**. Six months later, the
code shows *what* was chosen and can never show *why*, or what the alternatives
were, or what was known at the time. A reader who does not know the why has two
bad options: assume the decision was arbitrary and change it, or assume it was
sacred and work around it. An ADR gives them a third.

## The format

These records use **Michael Nygard's template** — the de facto standard:

```markdown
# NNNN. Title (a short noun phrase)

## Status
Accepted | Proposed | Deprecated | Superseded by ADR-XXXX

## Context
The forces at play: technical, business, operational. What is true that makes
this a decision rather than an obvious default? Written in full sentences and
in the present tense, describing the situation as it is.

## Decision
The response to those forces, stated actively: "We will…"

## Consequences
What becomes easier and what becomes harder — both. A record with only
positive consequences has not been thought about.
```

One decision per file, numbered `0001-`, `0002-`, … Numbers are never reused
and files are never deleted.

## Immutability

**An accepted ADR is never edited to change its decision.** If a decision is
reversed, write a new ADR that supersedes it, and update the old one's
*Status* line to point at the successor. The historical record of what was
believed at the time is the entire asset.

Typos, broken links and formatting are of course fair game.

## The records

| # | Title | Status |
| --- | --- | --- |
| [0001](./0001-process-path-management-bounded-context.md) | Process Path Management as a new Generic Subdomain bounded context | Accepted |
| [0002](./0002-yaml-to-kafka-cutover.md) | Cutting the fleet over from the static YAML catalogue to this service's events | Accepted |
| [0003](./0003-transactional-outbox.md) | Transactional outbox for the process-path Published Language | Accepted (stored message format superseded by 0016; per-path ordering amended by 0030) |
| [0004](./0004-rest-auth-adoption.md) | Adopting the fleet REST identity standard | Superseded by 0005 |
| [0005](./0005-remove-rest-auth.md) | Removing the REST auth layer | Accepted |
| [0006](./0006-mcp-server-second-inbound-adapter.md) | MCP server as a second inbound adapter | Accepted |
| [0007](./0007-analytical-data-product.md) | Analytical data product (report) via a separate analytics topic | Accepted (§1 analytics envelope superseded by 0016; trace-free note amended by 0029) |
| [0008](./0008-fclm-aligned-process-path-families.md) | Seven new process-path families aligned to real FC labor-tracking vocabulary | Accepted |
| [0009](./0009-destination-location-role-on-process-path.md) | Optional destination LocationRole on a ProcessPath | Accepted |
| [0010](./0010-fulfillment-capability-contract.md) | Process paths publish a fulfillment capability contract (cycle time, eligibility, CPT schedule) | Accepted |
| [0011](./0011-idempotency-key-middleware.md) | Transactional Idempotency-Key middleware for POST /process-paths | Accepted |
| [0012](./0012-kafka-dlq-and-graceful-shutdown.md) | Analytics-consumer dead-letter queue and graceful shutdown hardening | Accepted; mark/apply split amended by 0032 |
| [0013](./0013-kafka-writer-hash-balancer.md) | Hash balancer for the outbound Kafka writers, closing a latent partition-affinity gap | Accepted |
| [0014](./0014-horizontal-autoscaling-and-pgxpool-tuning.md) | Per-workload HorizontalPodAutoscaler and pgxpool MaxConns/statement_timeout tuning | Accepted |
| [0015](./0015-migrations-direct-postgres-connection.md) | Run golang-migrate against a direct Postgres connection, not PgBouncer | Accepted |
| [0016](./0016-cloudevents-mandatory-event-envelope.md) | CloudEvents 1.0 as the mandatory event envelope | Accepted |
| [0017](./0017-optimistic-concurrency-version-column.md) | Optimistic concurrency (version column) on ProcessPath and CPTSchedule | Accepted |
| [0018](./0018-outbox-lag-gauge-and-housekeeping-sweeper.md) | Outbox lag gauge and housekeeping sweeper | Accepted |
| [0019](./0019-standard-metrics-convention.md) | Adopting the fleet standard-metrics convention | Accepted |
| [0020](./0020-rfc-7807-problem-details.md) | Adopting RFC 7807 Problem Details for all HTTP error responses | Accepted |
| [0021](./0021-architecture-fitness-suite.md) | The architecture fitness test suite as a merge gate | Accepted |
| [0022](./0022-mfe-console-remote.md) | The operator console MFE remote and its chart component | Accepted |
| [0023](./0023-mcp-eval-and-governance-harness.md) | The MCP eval and governance harness | Accepted |
| [0024](./0024-bootretry-for-istio-native-sidecar-warmup.md) | Boot-time dial retry for the Istio native-sidecar warm-up race | Accepted |
| [0025](./0025-schemathesis-contract-job.md) | Schemathesis property-based contract testing against the live API | Accepted |
| [0026](./0026-reject-deactivation-of-paths-in-cpt-schedules.md) | Refuse to deactivate a process path that a CPT schedule still lists | Accepted |
| [0027](./0027-w3c-trace-context-on-kafka-headers.md) | Propagate W3C trace context in Kafka headers | Accepted |
| [0028](./0028-close-path-cpt-schedule-race-with-row-locks.md) | Close the path / CPT-schedule race with row locks | Accepted |
| [0029](./0029-analytics-binaries-telemetry-and-liveness.md) | Analytics binaries get telemetry and exit when the consumer loop dies | Accepted |
| [0030](./0030-outbox-relay-attempt-cap.md) | Outbox relay attempt cap | Accepted |
| [0031](./0031-reports-api-openapi-contract.md) | The reports API has its own OpenAPI contract | Accepted |
| [0032](./0032-analytics-claim-and-apply-in-one-transaction.md) | The analytics consumer's dedupe claim and projection write commit in one transaction | Accepted; amends 0012 |
| [0033](./0033-relocate-process-path.md) | A RELOCATE process path carries slot-plan moves as floor work | Accepted; companion to slotting-optimization ADR 0010; routing amended by 0034 |
| [0034](./0034-process-path-intake.md) | A process path declares its intake: which demand sources may route work onto it | Accepted; amends 0033, extends 0010 |
| [0035](./0035-dispatch-process-path.md) | A DISPATCH process path carries the transfer dispatch leg | Accepted; companion to fulfillment-execution ADR-0036; follows 0033, uses 0034's vocabulary |
| [0036](./0036-replenish-process-path.md) | A REPLENISH process path and a REPLENISHMENT demand source carry pick-face top-ups | Accepted; companion to wes-work-planning ADR 0042 and fulfillment-execution ADR 0050; follows 0033/0035, extends 0034's vocabulary |
| [0037](./0037-postgres-and-kafka-are-the-only-runtime.md) | Postgres and Kafka are the only runtime | Accepted; supersedes the in-memory fallback, log publisher and optional outbox of 0001/0003/0006/0007/0011/0025 |
| [0038](./0038-republish-catalogue-on-start.md) | Republish the whole current catalogue at startup | Accepted; extends 0003/0010; closes the replay-from-earliest vs. retention gap |
| [0039](./0039-a2a-inbound-adapter.md) | A2A inbound adapter (third driving adapter): two curated READ-ONLY skills over the same use cases as REST and MCP; message-only, problems answered in-band, delegation only | Accepted (skill ids superseded by 0046); follows 0006, mirrors the MCP read-only charter |
| [0040](./0040-adopt-fleet-rest-api-guideline.md) | Adopt the fleet REST API guideline: keyset-paged `GET /process-paths`, key reuse 409, `Idempotency-Replayed` | Accepted; amends 0011 |
| [0041](./0041-agent-authority-levels-and-complete-mcp-surface.md) | Agent authority levels and complete MCP surface: every MCP tool and A2A skill declares one level (all `L1` here; `com.warehouse/authority` meta, `authority:L<n>` tag), the MCP server is stateless (serves the 2026-07-28 revision), and the server gains one resource template and one prompt | Accepted; follows 0006, 0039 |
| [0042](./0042-process-flows.md) | `ProcessFlow`: the ordered stages (`path_id` + `process_type`) a workload passes through; full-state versioned `ProcessFlowDefined`/`Revised`/`Retired`; a path an active flow uses cannot be deactivated; read by warehouse-planning (its ADR 0025) | Accepted; extends 0001 next to 0034 |
| [0043](./0043-every-problem-type-has-a-replay-class.md) | Every problem type has a replay class: each RFC 7807 problem type this service can answer declares exactly one idempotency replay class (FINAL, OUTCOME, RETRYABLE) on its catalogue entry; a retryable refusal is not stored, so a retry is answered from the key row only when an outcome was stored. | Accepted; amends 0011 and 0040 |
| [0044](./0044-deployment-converges-the-declared-catalogue.md) | The deployment converges the declared catalogue: `cmd/pathmgmt-seed` embeds `catalogue/paths.json` and replicates `scripts/seed_catalogue.py` against the service's own REST API; a `post-install,post-upgrade` hook Job runs it, dark (`catalogueSeed.enabled=false`) until an image carrying the binary is live | Accepted; operationalizes 0033/0034, no contract change |
| [0045](./0045-the-analytics-consumer-waits-for-its-topic-before-joining.md) | The analytics consumer waits for its topic to exist before joining its group: topic metadata poll (fresh transport, 250 ms → 5 s, no upper bound, clean cancel), reader built lazily because kafka-go joins at `NewReader`; `/readyz` unchanged | Accepted (2026-12-13); additive; leaves 0037 decision 5 unchanged |
| [0046](./0046-a2a-card-has-two-catalogue-skills.md) | The A2A card consolidates the four per-endpoint read skills into two goal-shaped L1 skills, `process_path_catalogue` and `process_flow_catalogue` (optional id = one record, no id = list); same use cases and answers, MCP untouched | Accepted (2026-12-20); refines the skill surface of 0039 and 0042 |
| [0047](./0047-reserved-capability-namespaces-for-equipment.md) | Three capability namespaces are reserved for equipment-aware work (`access:<class>`, `hu:<unit>`, `equip:<type code>`; `access:FLOOR` never required): `access:`/`hu:` derived per task by the dispatch context, all three granted by equipment types, a path keeps one family capability; this service does not validate the prefixes (cost recorded); robots and WCS-tier equipment get no namespace | Accepted (2026-12-22); docs only; builds on 0010, respects 0008 |
| [0048](./0048-fleet-observability-standard-v2.md) | Fleet observability standard v2: telemetry in every binary, one HTTP chain with probes excluded, otelpgx, Kafka producer and consumer spans, one bounded span per MCP tool and A2A skill, no quoted input in logs or spans | Accepted (2026-12-25); amends 0007 and 0029 |

Each of these reconstructs a decision that is actually visible in this
repository's history or code — none is a generic placeholder.

## Proposing a new one

1. Copy the template above into `docs/docs/adr/NNNN-short-kebab-title.md`,
   taking the next free number.
2. Open it with **Status: Proposed**.
3. Write the *Context* before the *Decision*. If the context does not make the
   decision feel inevitable, the context is incomplete — or the decision is
   wrong.
4. Fill in *Consequences* honestly, including the ones you dislike.
5. Add it to the table above and to `sidebars.ts`.
6. Raise it as a pull request; the discussion belongs on the PR, not inside the
   record.
7. On merge, flip the status to **Accepted**.

## What deserves an ADR

Something is architecturally significant if reversing it later would be
expensive — it constrains the structure of the code, pins a contract other
teams depend on, or is costly to undo.

**Yes:** the bounded-context boundary decision; the integration transport and
envelope; a quality gate that blocks merges.

**No:** which linter rules are enabled; a library upgrade; a refactor with no
external consequence. Padding the log with trivia makes the significant records
harder to find.
