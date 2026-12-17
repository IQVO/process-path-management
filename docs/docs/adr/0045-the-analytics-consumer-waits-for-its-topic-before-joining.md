---
id: 0045-the-analytics-consumer-waits-for-its-topic-before-joining
slug: /adr/0045-the-analytics-consumer-waits-for-its-topic-before-joining
title: "0045. The analytics consumer waits for its topic before joining its group"
sidebar_label: "0045. Consumer waits for its topic"
description: "ADR 0045: the projector's analytics consumer polls topic metadata until warehouse.process-path-management.analytics exists and only then builds its kafka-go reader (which starts the group join at construction). No upper bound, clean cancel, never creates a topic, /readyz unchanged."
---

# 0045. The analytics consumer waits for its topic before joining its group

## Status

Accepted (2026-12-13). Additive: no contract, schema, environment variable or
readiness change. Applies the fleet fix first made in inbound-receiving (its
ADR 0028) to the one group consumer of this repository. It leaves
[ADR 0037](./0037-postgres-and-kafka-are-the-only-runtime.md) decision 5
("readiness checks the broker, not the topics") exactly as it is.

## Context

`cmd/pathmgmt-projector` runs one consumer group member over
`warehouse.process-path-management.analytics` (`AnalyticsConsumer`,
[ADR 0007](./0007-analytical-data-product.md)). That topic does not exist on a
fresh cluster until `cmd/pathmgmt`'s outbox relay makes its first write (the
broker auto-creates topics on first write; the service never creates one). The
projector can therefore start before its topic exists, and on kafka-go v0.4.51
that is unrecoverable without a restart:

- `kafkago.NewReader` starts the consumer group join at **construction**, not
  at the first fetch.
- kafka-go's group leader tolerates a missing topic and returns a generation
  with **empty assignments**.
- `WatchPartitionChanges` is off (the default, and this repository's reader),
  so nothing triggers the rebalance when the topic later appears: the
  heartbeat keeps the empty generation alive and the reader stays silent.

The reports side then answers an empty report forever while the relay publishes
happily.

Red-first evidence: `TestAnalyticsConsumerPicksUpTopicCreatedAfterStart`
(`internal/adapters/inbound/kafka/topic_wait_integration_test.go`) starts the
real consumer against a testcontainers Kafka
(`confluentinc/confluent-local:7.6.1`, `auto.create.topics.enable=false`) before
the topic exists, creates the topic 3 s later and publishes one valid
`ProcessPathCreated` analytics event. On unmodified `develop` it fails:
`the consumer picked the topic up after it appeared: not reached within 60s`;
with the wait it passes.

Two near-misses hide the defect on other setups, and the test is built around
them:

- On a broker with `auto.create.topics.enable=true` the consumer's own metadata
  round trips create the topic, so the missing-topic window never exists.
- On a fresh cluster the FIRST group join fails for several seconds with
  `[15] Group Coordinator Not Available` while the internal offsets topic
  bootstraps; a topic appearing inside that window beats the first successful
  join and masks the defect. The test bootstraps the coordinator with a
  throwaway group first.

## Decision

1. `AnalyticsConsumer.Run` waits (`topicWait`) until the consumed topic exists
   with a leader, polling the broker metadata, and only then builds its reader
   (`lazyReader`, `StartOffset: FirstOffset` unchanged): the join starts inside
   `kafkago.NewReader`, so the reader must not exist before the wait ends.
   `NewAnalyticsConsumerInGroup` no longer builds the reader; `Run` does,
   exactly once. A `Reader` injected on the struct (unit-test fakes) is used
   as-is, so the existing unit tests are unchanged. This is the only
   `kafkago.NewReader` site in non-test code.
2. Wait semantics: capped exponential backoff (250 ms doubling to 5 s), **no
   upper bound**, one INFO log per ~10 s naming the missing topics (`consumed
   topics do not exist yet; the consumer group has not joined`), and a
   cancelled context is a clean stop (`Run` returns nil, as it already does
   for a cancelled fetch). A probe error (broker down at boot) is retried
   exactly like a missing topic.
3. The probe never creates a topic. Each poll uses a FRESH `kafkago.Transport`
   (a shared transport serves metadata from its cached layout and would keep
   answering "does not exist" after the topic appeared); the transport's own
   discovery request asks for all topics and never names, or auto-creates, a
   missing one.
4. Topics stay OUT of `/readyz` (the projector's admin mux is unchanged). The
   wait sits in the consumer start path only.

## Consequences

- A fresh cluster converges without a pod restart: the first relay write
  creates the analytics topic, the wait ends, the group joins, the projection
  fills.
- A Kafka outage at projector boot no longer exits with a dial error: the wait
  retries (logging at most every ~10 s). A broker going away AFTER a successful
  join is unchanged: the reader error still returns from `Run` and the
  projector stops so it is restarted (D13).
- `Close()` before `Run`, or during the wait, releases only the DLQ writer.
- The dead-letter topic (`...analytics.dlq`) is a writer concern and is
  untouched: its writer keeps `AllowAutoTopicCreation`.
- No older ADR recorded this limit, so the index carries no status note on an
  earlier record; the row for this ADR is the record.
- The wait is a local copy (no shared module across repositories), as in the
  other fleet repositories that adopt it.

## Out of scope

- A `/readyz` change (rejected, ADR 0037 decision 5).
- kafka-go's `WatchPartitionChanges` as the alternative: a broader behavioural
  change than waiting once at startup, not verified against this defect.
- Topic creation by the service (ADR 0037 decision 5).
