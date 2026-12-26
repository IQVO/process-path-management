---
id: 0048-fleet-observability-standard-v2
slug: /adr/0048-fleet-observability-standard-v2
title: "0048. Fleet observability standard v2"
sidebar_label: "0048. Observability standard v2"
description: "ADR 0048: every binary sets up telemetry; one HTTP chain with probes excluded; otelhttp clients; otelpgx pools; Kafka producer and consumer spans; bounded MCP and A2A spans; no quoted input in logs or spans."
---

# 0048. Fleet observability standard v2

## Status

Accepted (2026-12-25). Observability only: no REST, event, MCP, A2A,
migration or business change. Amends the "trace-free" notes of
[ADR 0007](./0007-analytical-data-product.md) and
[ADR 0029](./0029-analytics-binaries-telemetry-and-liveness.md), and extends
[ADR 0027](./0027-w3c-trace-context-on-kafka-headers.md).

## Context

The service already exported traces and metrics, but the reports, MCP and A2A
servers had no request spans, the database and Kafka were invisible, the
catalogue seed Job had no telemetry, `/readyz` was traced, and MCP and A2A span
statuses carried error text that can quote the caller's input.

## Decision

- Every binary, including the `pathmgmt-seed` Job, calls `telemetry.Setup` and
  logs through the trace-aware handler.
- The REST, reports, MCP and A2A servers share one chain
  (`internal/adapters/httpobs`): RequestID, otelchi, request duration and
  active requests, request log, Recoverer. `/healthz` and `/readyz` are left
  out of spans, metrics and request logs.
- The reports client and the seed client use `otelhttp.NewTransport`.
- Every pgx pool has the `otelpgx` tracer and pool statistics. Parameter values
  are never recorded; errors whose text quotes a value (SQLSTATE class 22 and
  `P0001`) are not recorded on spans.
- One producer span per published message. A relayed message continues the
  trace stored on its outbox row, and its `traceparent` becomes the producer
  span's; a message without one still carries none. The analytics consumer and
  its dead-letter publish have their own spans.
- One span per MCP `tools/call`, including calls the SDK refuses, and per A2A
  skill. Span names come from a fixed set and statuses are fixed texts.
- A rejected CloudEvent or a Postgres error is logged and put on spans by its
  class only, in the `x-dlq-error` header too.

## Consequences

The `traceparent` consumers receive now names the producer span instead of the
request span; the trace id is unchanged. `/healthz` and `/readyz` no longer
appear in request logs. Diagnosing a dead-lettered message needs its raw
bytes, which the dead-letter topic keeps unchanged.
